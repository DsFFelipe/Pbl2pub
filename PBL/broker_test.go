package main

import (
	"sync"
	"testing"
)

// TestConcurrencyLoad simula múltiplos sensores injetando carga simultânea
// garantindo que o Mutex suporte a pressão sem data races ou corrupção de memória.
func TestConcurrencyLoad(t *testing.T) {
	broker := &BrokerState{
		LocalClock: 0,
		SharedList: make([]Request, 0),
		MySectorID: "Setor-Teste",
	}

	var wg sync.WaitGroup
	numeroRequisicoes := 1000

	// Injeta 1000 ocorrências simultâneas concorrendo pela mesma zona crítica
	for i := 0; i < numeroRequisicoes; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			req := Request{
				ReqID:    "Req-Carga",
				Priority: id % 5,
				SectorID: "Setor-Teste",
				Status:   "PENDENTE",
			}

			var reply bool
			err := broker.SubmitNewEvent(req, &reply)
			if err != nil || !reply {
				t.Errorf("Falha ao registrar evento concorrente.")
			}
		}(i)
	}

	wg.Wait()

	if len(broker.SharedList) != numeroRequisicoes {
		t.Fatalf("Integridade violada: Esperava %d, encontrou %d requisições", numeroRequisicoes, len(broker.SharedList))
	}

	if broker.LocalClock != numeroRequisicoes {
		t.Fatalf("Relógio Lógico corrompido sob carga: Esperava %d, obteve %d", numeroRequisicoes, broker.LocalClock)
	}
}

// TestTick valida a regra de Lamport: max(local, received) + 1.
func TestTick(t *testing.T) {
	state := &BrokerState{LocalClock: 5}

	state.Tick(3) // Cenário 1: 5 > 3 -> 5 + 1 = 6
	if state.LocalClock != 6 {
		t.Errorf("Erro no Tick: Esperava 6, obteve %d", state.LocalClock)
	}

	state.Tick(10) // Cenário 2: 10 > 6 -> 10 + 1 = 11
	if state.LocalClock != 11 {
		t.Errorf("Erro no Tick: Esperava 11, obteve %d", state.LocalClock)
	}
}

// TestSortList valida precedência: Prioridade > Clock > SectorID > ReqID
func TestSortList(t *testing.T) {
	state := &BrokerState{
		SharedList: []Request{
			{Priority: 1, LogicalClock: 10, SectorID: "Setor-B", Status: "PENDENTE", ReqID: "R1"},
			{Priority: 3, LogicalClock: 15, SectorID: "Setor-A", Status: "PENDENTE", ReqID: "R2"},
			{Priority: 3, LogicalClock: 10, SectorID: "Setor-C", Status: "PENDENTE", ReqID: "R3"},
			{Priority: 3, LogicalClock: 10, SectorID: "Setor-B", Status: "PENDENTE", ReqID: "R4"},
		},
	}

	state.SortList()

	expectedOrder := []string{"Setor-B", "Setor-C", "Setor-A", "Setor-B"}
	expectedPriorities := []int{3, 3, 3, 1}

	for i, req := range state.SharedList {
		if req.Priority != expectedPriorities[i] || req.SectorID != expectedOrder[i] {
			t.Errorf("Inconsistência no índice %d: obteve [Prio: %d, ID: %s]", i, req.Priority, req.SectorID)
		}
	}
}
