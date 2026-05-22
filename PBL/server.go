package main

import (
	"log"
	"net"
	"net/rpc"
	"strings"
)

// SyncState realiza o merge da fila local com a recebida por outro broker (Anti-Entropia).
// A assinatura obedece ao padrão net/rpc (exportada, dois argumentos, retorna error).
// Em PBL/server.go
// Em PBL/server.go
func (b *BrokerState) SyncState(msg SyncMessage, reply *bool) error {
	b.Lock()

	// Normaliza o ID da mensagem de rede antes de processar os mapas lógicos
	senderID := strings.ToUpper(strings.TrimSpace(msg.SenderID))

	// Registo temporal para validação de consenso
	if b.PeerClocks == nil {
		b.PeerClocks = make(map[string]int)
	}
	b.PeerClocks[senderID] = msg.SenderClock

	// CORREÇÃO DO ERRO 3: Reintegração Dinâmica (Fix do Split-Brain)
	if b.ActivePeers == nil {
		b.ActivePeers = make(map[string]bool)
	}
	if !b.ActivePeers[senderID] {
		log.Printf("RECUPERAÇÃO DETETADA: O setor %s regressou à malha ativa.", senderID)
		b.ActivePeers[senderID] = true
	}
	//hasChanges := false

	// Merge das listas usando msg.SharedList (LWW)
	for _, incomingReq := range msg.SharedList {
		found := false
		for i, localReq := range b.SharedList {
			if localReq.ReqID == incomingReq.ReqID {
				found = true
				// Lógica LWW (Last Write Wins) baseada na versão do estado
				if incomingReq.UpdateClock > localReq.UpdateClock {
					b.SharedList[i].Status = incomingReq.Status
					b.SharedList[i].UpdateClock = incomingReq.UpdateClock
					b.SharedList[i].AllocatedDrone = incomingReq.AllocatedDrone // Fix Erro 2
					//hasChanges = true
				} else if incomingReq.UpdateClock == localReq.UpdateClock && incomingReq.Status == "CONCLUIDO" && localReq.Status != "CONCLUIDO" {
					b.SharedList[i].Status = "CONCLUIDO"
					//hasChanges = true
				}
				break
			}
		}
		if !found {
			b.SharedList = append(b.SharedList, incomingReq)
			//hasChanges = true
		}
	}

	if msg.SenderClock > b.LocalClock {
		b.LocalClock = msg.SenderClock
	}
	b.LocalClock++ // Devemos sempre iterar o relógio ao trocar mensagens

	b.Unlock()

	b.SortList()
	*reply = true
	return nil
}

// StartRPCServer inicializa o servidor RPC escutando na porta especificada.
func StartRPCServer(port string, broker *BrokerState) {
	err := rpc.Register(broker)
	if err != nil {
		log.Fatalf("Risco crítico de falha: não foi possível registrar o RPC Broker: %v", err)
	}

	listener, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Risco crítico de falha: erro ao abrir TCP na porta %s: %v", port, err)
	}

	log.Printf("Servidor RPC de Setor iniciado. Escutando na porta %s...", port)

	// O accept é isolado em uma goroutine para não bloquear a malha de execução principal.
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				log.Printf("Erro ao aceitar conexão RPC: %v", err)
				continue
			}
			go rpc.ServeConn(conn)
		}
	}()
}

func (b *BrokerState) SubmitNewEvent(req Request, reply *bool) error {
	b.Lock()

	// Atualiza o relógio lógico de Lamport para o novo evento
	b.LocalClock++
	req.LogicalClock = b.LocalClock
	req.UpdateClock = 1
	// Registra na fila distribuída
	b.SharedList = append(b.SharedList, req)
	b.Unlock() // É mandatório liberar o lock antes de ordenar

	// Ordena com a nova requisição (Prioridade > Tempo > ID)
	b.SortList()

	log.Printf(">>> NOVA OCORRÊNCIA REGISTRADA: Prioridade %d (Relógio Lógico: %d)", req.Priority, req.LogicalClock)
	*reply = true
	return nil
}
