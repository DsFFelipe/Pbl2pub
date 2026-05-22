package main

import (
	"sort"
	"sync"
)

// Request representa uma solicitação de drone no sistema.
// O Status deve transitar estritamente entre 'PENDENTE' ou 'ATENDIDO'.
type Request struct {
	ReqID          string
	Priority       int
	LogicalClock   int
	SectorID       string
	Status         string
	UpdateClock    int
	AllocatedDrone string
}

type SyncMessage struct {
	SenderID    string
	SenderClock int
	SharedList  []Request
}

// BrokerState mantém o estado local do setor na rede descentralizada.
// A Mutex garante o acesso seguro à SharedList em um ambiente com múltiplas goroutines de chamadas RPC.
type BrokerState struct {
	sync.Mutex
	SharedList     []Request
	ActivePool     int
	MySectorID     string
	LocalClock     int
	PeerClocks     map[string]int
	ActivePeers    map[string]bool
	ActiveMonitors map[string]bool // NOVO: Rastreia quais missões possuem uma goroutine de monitoramento ativa localmente
}

// Tick atualiza o relógio lógico local aplicando a regra de Lamport.
// O relógio é ajustado para o valor máximo entre o tempo local e o tempo recebido, mais um.
func (b *BrokerState) Tick(receivedClock int) {
	b.Lock()
	defer b.Unlock()

	if receivedClock > b.LocalClock {
		b.LocalClock = receivedClock
	}
	b.LocalClock++
}

// SortList executa a ordenação total da fila distribuída (SharedList).
// A ordenação utiliza a biblioteca padrão de forma eficiente e segue uma precedência estrita.
func (b *BrokerState) SortList() {
	b.Lock()
	defer b.Unlock()

	sort.Slice(b.SharedList, func(i, j int) bool {
		// Chave 1: Prioridade
		if b.SharedList[i].Priority != b.SharedList[j].Priority {
			return b.SharedList[i].Priority > b.SharedList[j].Priority
		}
		// Chave 2: Relógio Lógico
		if b.SharedList[i].LogicalClock != b.SharedList[j].LogicalClock {
			return b.SharedList[i].LogicalClock < b.SharedList[j].LogicalClock
		}
		// Chave 3: ID do Setor
		if b.SharedList[i].SectorID != b.SharedList[j].SectorID {
			return b.SharedList[i].SectorID < b.SharedList[j].SectorID
		}
		// Chave 4: ReqID Absoluto (garante desempate pós-reboot)
		return b.SharedList[i].ReqID < b.SharedList[j].ReqID
	})
}

func (b *BrokerState) IsResponsibleFor(targetSector string) bool {
	// 1. Sou dono natural da requisição
	if targetSector == b.MySectorID {
		return true
	}

	// 2. Verifica se o setor original da requisição ainda está ativo
	if b.ActivePeers[targetSector] {
		return false // Nó está vivo, ele mesmo despachará o seu drone
	}

	// 3. O nó original caiu. Elegemos o nó sobrevivente com o menor ID (ordem alfabética)
	// para herdar a ocorrência e evitar despachos duplicados.
	menorIDAtivo := b.MySectorID
	for peerID, isAlive := range b.ActivePeers {
		if isAlive && peerID < menorIDAtivo {
			menorIDAtivo = peerID
		}
	}

	// Se o meu ID for o menor entre os sobreviventes, eu assumo a responsabilidade
	return menorIDAtivo == b.MySectorID
}

func (b *BrokerState) PruneSharedList() {
	b.Lock()
	defer b.Unlock()

	prunedList := make([]Request, 0, len(b.SharedList))

	for _, req := range b.SharedList {
		// Mantém missões em andamento
		if req.Status != "CONCLUIDO" {
			prunedList = append(prunedList, req)
			continue
		}

		// SE estiver CONCLUIDO, apagamos apenas se já ficou para trás no relógio lógico.
		// Exemplo: Diferença de 50 ciclos lógicos garante que todos os peers já sincronizaram.
		if (b.LocalClock - req.LogicalClock) < 50 {
			prunedList = append(prunedList, req) // Mantém a lápide por mais um tempo
		}
	}

	b.SharedList = prunedList
}
