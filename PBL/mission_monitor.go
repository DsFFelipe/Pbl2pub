package main

import (
	"log"
	"net"
	"net/rpc"
	"time"
)

// StartMissionMonitor inicia o monitoramento e finaliza a missão após 15 segundos.
// Agora recebe o requestClock para identificar univocamente a ocorrência.
// StartMissionMonitor recebe agora o targetSectorID
// StartMissionMonitor recebe agora o reqID absoluto
func StartMissionMonitor(broker *BrokerState, allocatedDroneIP string, reqID string, targetSectorID string) {
	go func() {
		defer func() {
			broker.Lock()
			delete(broker.ActiveMonitors, reqID)
			broker.Unlock()
		}()

		log.Printf("Monitorando missão no drone %s. Ocorrência: %s (ID: %s)", allocatedDroneIP, targetSectorID, reqID)

		timeoutMissao := time.After(15 * time.Second)
		tickerPing := time.NewTicker(3 * time.Second)
		defer tickerPing.Stop()

		// NOVO: Previne "thrashing" por latência transitória na rede
		falhasConsecutivas := 0

		for {
			select {
			case <-timeoutMissao:
				log.Printf(">>> MISSÃO CONCLUÍDA de %s! Liberando drone %s...", targetSectorID, allocatedDroneIP)

				client, err := rpc.Dial("tcp", allocatedDroneIP)
				if err == nil {
					var reply bool
					client.Call("DroneState.LiberarDrone", "", &reply)
					client.Close()
				}

				broker.Lock()
				for i, req := range broker.SharedList {
					if req.ReqID == reqID && req.Status == "ATENDIDO" {
						broker.SharedList[i].Status = "CONCLUIDO"
						broker.SharedList[i].UpdateClock++ // Avança a versão do estado para 2
						break
					}
				}
				broker.Unlock()
				broker.SortList()
				return

			case <-tickerPing.C:
				conn, err := net.DialTimeout("tcp", allocatedDroneIP, 2*time.Second)
				if err != nil {
					falhasConsecutivas++
					log.Printf("[WARNING] Atraso no ping do drone %s (Falha %d/3)", allocatedDroneIP, falhasConsecutivas)

					if falhasConsecutivas >= 3 {
						log.Printf("[CRITICAL] Falha confirmada no drone %s. Acionando replanejamento!", allocatedDroneIP)
						replanMission(broker, reqID, targetSectorID)
						return
					}
					// Rede instável, aguarda o próximo tick em vez de abortar imediatamente
					continue
				}

				// Conexão bem-sucedida, o drone está vivo. Zera o contador de falhas.
				falhasConsecutivas = 0

				client := rpc.NewClient(conn)
				var reply bool
				call := client.Go("DroneState.Ping", "", &reply, nil)

				// Aguarda resposta do ping de forma não bloqueante
				select {
				case <-call.Done:
					if call.Error != nil {
						client.Close()
					}
				case <-time.After(2 * time.Second):
					client.Close()
				}
			}
		}
	}()
}

// mission_monitor.go - Na função de tratamento de regressão
func replanMission(broker *BrokerState, reqID string, targetSectorID string) {
	broker.Lock()
	log.Printf("Revertendo requisição %s (ID: %s) para PENDENTE.", targetSectorID, reqID)

	var droneAlocado string
	for i, req := range broker.SharedList {
		if req.ReqID == reqID {
			droneAlocado = req.AllocatedDrone
			broker.SharedList[i].Status = "PENDENTE"
			broker.SharedList[i].AllocatedDrone = "" // Limpa o rastro
			broker.SharedList[i].UpdateClock++       // Eleva a versão para forçar a aceitação do rollback na malha
			break
		}
	}
	broker.Unlock()
	broker.SortList()

	// Tentativa de "Best Effort" para liberar o recurso físico do drone
	if droneAlocado != "" {
		client, err := rpc.Dial("tcp", droneAlocado)
		if err == nil {
			var reply bool
			client.Call("DroneState.LiberarDrone", "", &reply)
			client.Close()
		}
	}
}
