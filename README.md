# Rota das Coisas: Coordenação Descentralizada de Enxame de Drones

Este projeto implementa um sistema distribuído e descentralizado para o despacho e coordenação de drones autônomos. A arquitetura foi desenhada para eliminar pontos únicos de falha através de uma malha *All-to-All*, utilizando chamadas RPC (Remote Procedure Call) para comunicação e Relógios Lógicos de Lamport para garantir a ordenação e o consenso global dos eventos.

O sistema é construído utilizando a linguagem Go na versão 1.26.3.

## 🏗️ Arquitetura do Sistema

O ambiente distribuído é composto por três tipos principais de nós, todos containerizados via Docker:

1. **Brokers (Setores)**: Atuam como os nós principais da malha descentralizada. Eles recebem ocorrências, sincronizam o estado da fila através de processos de Anti-Entropia e executam algoritmos de consenso para eleger qual requisição despachará os drones físicos disponíveis.
2. **Sensores**: Simulam injetores de carga autônomos. Eles geram eventos aleatórios (com diferentes prioridades) e os enviam via RPC para o broker responsável pelo seu setor.
3. **Drones**: Representam os recursos físicos. Possuem uma máquina de estado própria (`LIVRE` ou `EM_MISSAO`) e implementam mecanismos de tolerância a falhas, como a expiração de *leases* (heartbeats) caso percam a conexão com o broker que os despachou.

## ⚙️ Mecanismos Chave

* **Relógios Lógicos de Lamport**: Utilizados para manter a precedência temporal de requisições concorrentes em diferentes setores.
* **Consenso e Fila Distribuída (LWW)**: Os brokers compartilham uma lista de requisições (`SharedList`). A ordenação é garantida pelas regras estritas de: `Prioridade > Tempo Lógico > ID do Setor`.
* **Tolerância a Falhas e Recuperação**: 
  * Se um broker falha, as requisições pendentes são herdadas de forma determinística pelo setor sobrevivente com o menor ID.
  * O `mission_monitor` avalia a estabilidade da rede; se um drone fica inacessível por três pings consecutivos, a missão sofre um *replan* (rollback).
* **Compilação Condicional**: O projeto utiliza um único `Dockerfile` *multi-stage* que compila o binário correto (Broker, Drone ou Sensor) dependendo do argumento `APP_TYPE` injetado no momento do build.

## 🚀 Como Executar

### Pré-requisitos
* Docker e Docker Compose instalados.

### Configurações de Ambiente
O sistema utiliza um arquivo `.env` para orquestrar as portas e endereços físicos na rede virtual. As configurações de rede definem IPs estáticos de referência e portas expostas mapeadas para os hosts e para cada drone (como as portas `9091` e `9092`).

### Inicializando a Malha

1. Clone o repositório e navegue até a pasta raiz do projeto.
2. Certifique-se de que o arquivo `.env` está configurado corretamente na raiz.
3. Execute o comando de orquestração do Docker Compose:

```bash
docker-compose up --build
