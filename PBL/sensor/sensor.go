package main

import (
	"fmt"
	"log"
	"math/rand"
	"net" // NOVO: Necessário para o DialTimeout
	"net/rpc"
	"os"
	"time"
)

// Request reflete a estrutura exata exigida pelo sistema distribuído.
type Request struct {
	ReqID        string
	Priority     int
	LogicalClock int
	SectorID     string
	Status       string
	UpdateClock  int
}

func main() {
	brokerTarget := os.Getenv("BROKER_TARGET")
	sectorID := os.Getenv("SECTOR_ID")

	if brokerTarget == "" || sectorID == "" {
		log.Fatal("Risco crítico de falha na inicialização: BROKER_TARGET ou SECTOR_ID ausentes.")
	}

	rand.Seed(time.Now().UnixNano())
	log.Printf("Sensor Autônomo ativado no setor [%s]. Alvo de injeção RPC: %s", sectorID, brokerTarget)

	for {
		sleepTime := time.Duration(rand.Intn(11)+5) * time.Second
		time.Sleep(sleepTime)

		req := Request{
			ReqID:        fmt.Sprintf("%s-%d", sectorID, time.Now().UnixNano()),
			Priority:     rand.Intn(5) + 1,
			LogicalClock: 0,
			SectorID:     sectorID,
			Status:       "PENDENTE",
			UpdateClock:  0,
		}

		// CORREÇÃO DO PROBLEMA 4: Controlo estrito de bloqueio de I/O
		// Substitui o rpc.Dial bloqueante por net.DialTimeout
		conn, err := net.DialTimeout("tcp", brokerTarget, 2*time.Second)
		if err != nil {
			log.Printf("[Aviso] O Broker %s está inacessível (Timeout). Ocorrência %s retida para a próxima iteração.", brokerTarget, req.ReqID)
			continue
		}

		// Imposição de limite temporal físico no descritor de ficheiros (file descriptor)
		// para prevenir deadlocks durante as operações TCP Read/Write do RPC
		conn.SetDeadline(time.Now().Add(3 * time.Second))

		// Envolve a ligação protegida num cliente RPC
		client := rpc.NewClient(conn)

		var reply bool
		err = client.Call("BrokerState.SubmitNewEvent", req, &reply)
		if err != nil {
			log.Printf("[Erro] Falha ao despachar carga RPC para %s: %v", brokerTarget, err)
			client.Close()
			continue
		}

		log.Printf("[Sensor %s] Nova ocorrência injetada -> Prioridade: %d (ID: %s)", sectorID, req.Priority, req.ReqID)
		client.Close()
	}
}
