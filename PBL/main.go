package main

import (
	"log"
	"net"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func main() {
	// Leitura de Variáveis de Ambiente
	mySectorID := strings.ToUpper(strings.TrimSpace(os.Getenv("SECTOR_ID")))
	port := os.Getenv("PORT")
	peersEnv := os.Getenv("PEERS")

	activePoolStr := os.Getenv("ACTIVE_POOL")
	activePool, err := strconv.Atoi(activePoolStr)
	if err != nil || activePool <= 0 {
		activePool = 2 // Fallback conforme docker-compose
	}

	if mySectorID == "" || port == "" {
		log.Fatal("Erro fatal: SECTOR_ID ou PORT não definidos.")
	}

	// Inicialização do Estado do Broker
	broker := &BrokerState{
		ActivePool:     activePool,
		MySectorID:     mySectorID,
		LocalClock:     0,
		SharedList:     make([]Request, 0),
		PeerClocks:     make(map[string]int),
		ActivePeers:    make(map[string]bool),
		ActiveMonitors: make(map[string]bool), // Rastreia monitorização ativa localmente
	}

	// Inicializa o Servidor RPC de Entrada
	StartRPCServer(port, broker)

	// Prepara a lista de Peers (Malha All-to-All)
	peerMap := make(map[string]string)
	if peersEnv != "" {
		for _, p := range strings.Split(peersEnv, ",") {
			parts := strings.Split(p, "=")
			if len(parts) == 2 {
				// Normaliza a chave do peer para garantir paridade com msg.SenderID
				peerID := strings.ToUpper(strings.TrimSpace(parts[0]))
				peerMap[peerID] = strings.TrimSpace(parts[1])
				broker.ActivePeers[peerID] = true
			}
		}
	}

	// Ciclo de Consenso (Sincronização periódica)
	for {
		time.Sleep(5 * time.Second)
		log.Println("Iniciando ciclo de sincronização...")

		broker.Lock()
		copyList := make([]Request, len(broker.SharedList))
		copy(copyList, broker.SharedList)

		msg := SyncMessage{
			SenderID:    broker.MySectorID,
			SenderClock: broker.LocalClock,
			SharedList:  copyList,
		}
		broker.Unlock()

		// CORREÇÃO DO PROBLEMA 2: Sincronização concorrente e isolamento de I/O
		var wg sync.WaitGroup

		// Sincronização com os pares ativos
		for peerSectorID, peerAddr := range peerMap {
			wg.Add(1)

			// O isolamento numa goroutine garante que se o buffer TCP da máquina de destino
			// bloquear a escrita de client.Go, o laço principal do broker não sofrerá dead-lock.
			go func(pID, pAddr string) {
				defer wg.Done()

				// Abertura de conexão com timeout estrito
				conn, err := net.DialTimeout("tcp", pAddr, 2*time.Second)
				if err != nil {
					log.Printf("Setor %s inalcançável (timeout de rede). Tratando falha...", pID)
					handleNodeFailure(broker, pID)
					return
				}

				// Impõe Deadline físico na placa de rede para evitar deadlocks de I/O na escrita
				conn.SetDeadline(time.Now().Add(3 * time.Second))
				client := rpc.NewClient(conn)

				var reply bool
				// A escrita síncrona subjacente na rede agora ocorre unicamente neste processo leve
				call := client.Go("BrokerState.SyncState", msg, &reply, nil)

				select {
				case <-call.Done:
					if call.Error != nil {
						handleNodeFailure(broker, pID)
					}
				case <-time.After(2 * time.Second):
					log.Printf("Timeout lógico no setor %s.", pID)
					handleNodeFailure(broker, pID)
				}
				client.Close()
			}(peerSectorID, peerAddr)
		}

		// O laço principal aguarda concorrentemente que todas as operações de rede terminem
		wg.Wait()

		// Log visual da Fila Distribuída
		broker.Lock()
		log.Printf("--- FILA DISTRIBUÍDA (%s) ---", broker.MySectorID)
		for i, req := range broker.SharedList {
			log.Printf("[%d] ID: %s | Prio: %d | Status: %s", i+1, req.ReqID, req.Priority, req.Status)
		}
		broker.Unlock()

		// Limpeza de Memória
		broker.PruneSharedList()

		// 5. Avaliação de Alocação e Recuperação de Monitores
		evaluateTopMAllocation(broker)
		recoverOrphanMonitors(broker)
	}
}

func getAvailableDrones() int {
	dronesEnv := os.Getenv("DRONES_TARGETS")
	if dronesEnv == "" {
		return 0
	}
	drones := strings.Split(dronesEnv, ",")
	vivosELivres := 0

	for _, droneAddr := range drones {
		// Abre conexão TCP rápida
		conn, err := net.DialTimeout("tcp", droneAddr, 200*time.Millisecond)
		if err == nil {
			// Previne bloqueio caso o drone não responda à leitura em tempo útil
			conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
			client := rpc.NewClient(conn)

			var isLivre bool
			// Valida explicitamente se a máquina de estado remota está LIVRE
			errCall := client.Call("DroneState.ObterStatus", "", &isLivre)
			if errCall == nil && isLivre {
				vivosELivres++
			}
			client.Close()
		}
	}
	return vivosELivres
}

// handleNodeFailure gerencia a queda de um broker
func handleNodeFailure(broker *BrokerState, failedSectorID string) {
	broker.Lock()
	delete(broker.ActivePeers, failedSectorID)
	delete(broker.PeerClocks, failedSectorID)
	log.Printf("Setor %s removido. Suas missões serão herdadas deterministicamente.", failedSectorID)
	broker.Unlock()

	broker.SortList()
}

// evaluateTopMAllocation decide o despacho baseado no consenso global
func evaluateTopMAllocation(broker *BrokerState) {
	// 1. Descobre o "M" dinâmico (quantos drones sobrevivem na malha)
	dronesDisponiveis := getAvailableDrones()

	broker.Lock() // INICIA A PROTEÇÃO (Evita Data Race)

	ativosNaFrente := 0
	var reqParaDespacho *Request // Ponteiro para a candidata a ser despachada

	for i := range broker.SharedList {
		req := &broker.SharedList[i]

		if req.Status == "CONCLUIDO" || req.Status == "ATENDIDO" {
			continue // Ignora o que já saiu da disputa por drones LIVRES
		}

		// Se o pedido é meu (ou sou herdeiro) e está PENDENTE
		if broker.IsResponsibleFor(req.SectorID) && req.Status == "PENDENTE" {
			// Se o número de pedidos PENDENTES à frente é menor que a capacidade, estou no Top M
			if ativosNaFrente < dronesDisponiveis {
				// Validação do Consenso DENTRO do Lock para ESTA requisição
				consensoAlcancado := true
				for peerID, isAlive := range broker.ActivePeers {
					if !isAlive {
						continue // Não exige consenso de setor abatido
					}
					lastClock, exists := broker.PeerClocks[peerID]
					// Impede despacho apenas se o nó ativo ainda não enxergou o estado atual
					if !exists || lastClock < req.LogicalClock {
						consensoAlcancado = false
						break
					}
				}

				// Se a requisição atual atingiu consenso na malha, ela é selecionada
				if consensoAlcancado {
					reqParaDespacho = req
					break // Encontramos a primeira da fila elegível, cessa a busca
				}
			}
		}

		// Incrementa penalização posicional na fila lógica
		ativosNaFrente++
	}

	// 2. Extração segura dos dados antes do destravamento do Mutex
	var minhaReqID, setorResponsavel string
	souTopM := (reqParaDespacho != nil)

	if souTopM {
		minhaReqID = reqParaDespacho.ReqID
		setorResponsavel = reqParaDespacho.SectorID
	}

	broker.Unlock() // LIBERA O LOCK ANTES DE FAZER CHAMADAS DE REDE

	// 3. Despacho Seguro
	if souTopM {
		log.Printf("CONSENSO ATINGIDO: Despachando drone para Req %s...", minhaReqID)

		dronesEnv := os.Getenv("DRONES_TARGETS")
		drones := strings.Split(dronesEnv, ",")

		for _, droneAddr := range drones {
			conn, err := net.DialTimeout("tcp", droneAddr, 2*time.Second)
			if err != nil {
				continue
			}

			// Deadline de segurança para o despacho
			conn.SetDeadline(time.Now().Add(3 * time.Second))
			client := rpc.NewClient(conn)

			var reply bool
			err = client.Call("DroneState.ConfirmarDespacho", setorResponsavel, &reply)

			if err == nil && reply == true {
				log.Printf("Drone %s alocado para %s (ID: %s)", droneAddr, setorResponsavel, minhaReqID)

				broker.Lock()
				for i, req := range broker.SharedList {
					if req.ReqID == minhaReqID && req.Status == "PENDENTE" {
						broker.SharedList[i].Status = "ATENDIDO"
						broker.SharedList[i].AllocatedDrone = droneAddr
						broker.SharedList[i].UpdateClock++
						broker.ActiveMonitors[minhaReqID] = true
						break
					}
				}
				broker.Unlock()
				broker.SortList()

				go StartMissionMonitor(broker, droneAddr, minhaReqID, setorResponsavel)
				client.Close()
				break
			}
			client.Close()
		}
	}
}

// recoverOrphanMonitors reconstrói a monitorização de missões órfãs herdadas após falhas
func recoverOrphanMonitors(broker *BrokerState) {
	broker.Lock()
	defer broker.Unlock()

	for _, req := range broker.SharedList {
		// Se a missão está ativa, eu sou o herdeiro e ainda não iniciei a goroutine local
		if req.Status == "ATENDIDO" && broker.IsResponsibleFor(req.SectorID) && !broker.ActiveMonitors[req.ReqID] {
			if req.AllocatedDrone != "" {
				broker.ActiveMonitors[req.ReqID] = true
				log.Printf("RECUPERAÇÃO: Assumindo monitorização órfã de %s no drone %s", req.ReqID, req.AllocatedDrone)
				StartMissionMonitor(broker, req.AllocatedDrone, req.ReqID, req.SectorID)
			}
		}
	}
}
