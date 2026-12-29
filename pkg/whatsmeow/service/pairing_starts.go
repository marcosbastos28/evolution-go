package whatsmeow_service

import (
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
)

// Intervalo mínimo entre duas aberturas de sessão de pareamento da mesma instância. O QR é
// consultado a cada poucos segundos; sem isso cada consulta abriria um cliente.
var pairingRetryInterval = 15 * time.Second

// Uma conexão que não termina (proxy pendurado, por exemplo) deixa de segurar novas tentativas.
var pairingConnectTimeout = 90 * time.Second

// Quanto esperar o laço do StartClient receber o sinal de encerramento (ele olha a cada 1 s).
const killSignalTimeout = 10 * time.Second

type clientStart struct {
	at         time.Time
	connecting bool
}

// clientStarts registra a última abertura de cliente de cada instância.
type clientStarts struct {
	mu   sync.Mutex
	last map[string]*clientStart
}

func newClientStarts() *clientStarts {
	return &clientStarts{last: make(map[string]*clientStart)}
}

// begin marca uma abertura em andamento. A função devolvida encerra só esta abertura.
func (s *clientStarts) begin(instanceId string) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := &clientStart{at: time.Now(), connecting: true}
	s.last[instanceId] = start
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		start.connecting = false
	}
}

// claim reserva uma nova abertura; false se há uma em andamento ou se a última foi há pouco.
func (s *clientStarts) claim(instanceId string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if last := s.last[instanceId]; last != nil {
		elapsed := time.Since(last.at)
		if elapsed < pairingRetryInterval || (last.connecting && elapsed < pairingConnectTimeout) {
			return false
		}
	}
	s.last[instanceId] = &clientStart{at: time.Now()}
	return true
}

// EnsurePairingClient abre uma sessão nova quando a instância não tem cliente ou tem um que nunca
// pareou e está desconectado (a conexão falhou ou foi recusada). Cliente conectado ou já pareado
// não é tocado. Devolve true quando abriu.
func (w whatsmeowService) EnsurePairingClient(instanceId string) (bool, error) {
	client := w.clientPointer[instanceId]
	if client != nil && (client.IsConnected() || client.Store.ID != nil) {
		return false, nil
	}
	if !w.starts.claim(instanceId) {
		return false, nil
	}
	if client == nil {
		return true, w.StartInstance(instanceId)
	}
	w.loggerWrapper.GetLogger(instanceId).LogWarn("[%s] Unpaired client is disconnected, starting a new one", instanceId)
	return true, w.ReconnectClient(instanceId)
}

// dropClient tira o cliente dos mapas, se ainda for o registrado.
func (w whatsmeowService) dropClient(instanceId string, client *whatsmeow.Client) {
	if w.clientPointer[instanceId] != client {
		return
	}
	delete(w.clientPointer, instanceId)
	delete(w.myClientPointer, instanceId)
}

// waitForKill segura o StartClient enquanto o cliente é o registrado da instância. Devolve true
// quando pediram para reiniciar; false quando ele foi substituído ou a instância foi removida.
func (w whatsmeowService) waitForKill(instanceId string, client *whatsmeow.Client, kill <-chan bool) bool {
	for w.clientPointer[instanceId] == client {
		select {
		case _, open := <-kill:
			return open
		case <-time.After(time.Second):
		}
	}
	return false
}

// superseded diz se outro cliente já assumiu a instância.
func (mycli *MyClient) superseded() bool {
	current := mycli.clientPointer[mycli.userID]
	return current != nil && current != mycli.WAClient
}

// signalKill pede ao StartClient deste cliente (e não ao de um mais novo) para encerrar e reiniciar.
func (mycli *MyClient) signalKill() {
	select {
	case mycli.kill <- true:
	case <-time.After(killSignalTimeout):
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Client loop is gone, kill signal dropped", mycli.userID)
	}
}
