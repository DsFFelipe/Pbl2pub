package main

import (
	"log"
	"net"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// DroneState representa o estado físico isolado de um drone no sistema.
type DroneState struct {
	sync.Mutex
	ID         string
	Status     string    // 'LIVRE' ou 'EM_MISSAO'
	UltimoPing time.Time // Controle de Lease para tolerância a falhas de rede
}

// ConfirmarDespacho é invocado pelo Broker. Altera o status garantindo exclusão mútua local.
func (d *DroneState) ConfirmarDespacho(sectorID string, reply *bool) error {
	d.Lock()
	defer d.Unlock()

	if d.Status == "LIVRE" {
		d.Status = "EM_MISSAO"
		d.UltimoPing = time.Now() // Inicia a contagem do lease
		*reply = true
		log.Printf("[Drone %s] Despacho APROVADO. Iniciando missão no setor: %s", d.ID, sectorID)

		// Inicia monitoramento isolado de conectividade
		go d.monitorarLease()
	} else {
		*reply = false
		log.Printf("[Drone %s] Despacho NEGADO. Drone já encontra-se %s", d.ID, d.Status)
	}
	return nil
}

// LiberarDrone é invocado quando a missão é concluída pelo broker.
func (d *DroneState) LiberarDrone(args string, reply *bool) error {
	d.Lock()
	defer d.Unlock()

	d.Status = "LIVRE"
	*reply = true
	log.Printf("[Drone %s] Operação finalizada pelo Broker. Status retornado para LIVRE", d.ID)
	return nil
}

// Ping atua como mecanismo de heartbeat e renova o Lease do drone.
func (d *DroneState) Ping(args string, reply *bool) error {
	d.Lock()
	defer d.Unlock()

	d.UltimoPing = time.Now() // Renova o tempo de vida da missão
	*reply = true
	return nil
}

// monitorarLease garante que o drone não fique operando infinitamente caso o broker morra.
func (d *DroneState) monitorarLease() {
	for {
		time.Sleep(2 * time.Second)

		d.Lock()
		if d.Status == "LIVRE" {
			d.Unlock()
			return // Missão foi encerrada via fluxo normal (LiberarDrone)
		}

		// Se passar de 9 segundos sem receber Ping (ex: rede particionada)
		if time.Since(d.UltimoPing) > 9*time.Second {
			log.Printf("[CRÍTICO] Drone %s perdeu contato com o Broker. Abortando missão fisicamente e retornando para LIVRE.", d.ID)
			d.Status = "LIVRE"
			d.Unlock()
			return
		}
		d.Unlock()
	}
}

// ObterStatus retorna a disponibilidade física do drone para a malha de brokers.
// Este método é vital para o cálculo dinâmico (Top-M) de despachos.
func (d *DroneState) ObterStatus(args string, reply *bool) error {
	d.Lock()
	defer d.Unlock()

	// Se o status local apontar que está LIVRE, a resposta RPC será true
	*reply = (d.Status == "LIVRE")
	return nil
}

func main() {
	droneID := os.Getenv("DRONE_ID")
	port := os.Getenv("PORT")

	if port == "" {
		log.Fatal("Risco crítico de falha: Variável PORT não definida.")
	}
	if droneID == "" {
		droneID = "DRONE_DEFAULT"
	}

	drone := &DroneState{
		ID:     droneID,
		Status: "LIVRE",
	}

	err := rpc.Register(drone)
	if err != nil {
		log.Fatalf("Falha crítica ao registrar interface RPC: %v", err)
	}

	listener, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Falha crítica ao vincular porta TCP %s: %v", port, err)
	}

	log.Printf("Drone Autônomo [%s] operacional e aguardando na porta %s...", drone.ID, port)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Erro temporário ao aceitar conexão: %v", err)
			continue
		}
		go rpc.ServeConn(conn)
	}
}
