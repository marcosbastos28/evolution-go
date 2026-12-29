package whatsmeow_service

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	config "github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	_ "modernc.org/sqlite"
)

const testInstance = "inst"

// Proxy numa porta fechada: a conexão falha na hora, sem sair da máquina.
const deadProxy = `{"protocol":"http","host":"127.0.0.1","port":"1"}`

type fakeInstances struct {
	instance_repository.InstanceRepository
	mu       sync.Mutex
	instance instance_model.Instance
	reads    int
}

func (r *fakeInstances) GetInstanceByID(string) (*instance_model.Instance, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	copied := r.instance
	return &copied, nil
}

func (r *fakeInstances) UpdateConnected(_ string, connected bool, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.instance.Connected, r.instance.DisconnectReason = connected, reason
	return nil
}

func (r *fakeInstances) UpdateQrcode(_ string, qr string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.instance.Qrcode = qr
	return nil
}

func (r *fakeInstances) qr() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.instance.Qrcode
}

func newTestService(t *testing.T) (whatsmeowService, *fakeInstances) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "dbdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Versão em cache: o teste não consulta o WhatsApp Web.
	cachedWebVersion, cachedWebVersionAt = &clientVersion{2, 3000, 1}, time.Now()
	sharedStore = nil
	t.Cleanup(func() {
		if sharedStore != nil {
			sharedStore.Close()
			sharedStore = nil
		}
	})

	cfg := &config.Config{LogType: "json", LogDirectory: dir}
	repo := &fakeInstances{instance: instance_model.Instance{Id: testInstance, Token: "t", Events: "MESSAGE", Proxy: deadProxy}}
	return whatsmeowService{
		instanceRepository: repo,
		config:             cfg,
		killChannel:        map[string](chan bool){},
		userInfoCache:      cache.New(time.Minute, time.Minute),
		clientPointer:      map[string]*whatsmeow.Client{},
		myClientPointer:    map[string]*MyClient{},
		exPath:             dir,
		processedMessages:  cache.New(time.Minute, time.Minute),
		loggerWrapper:      logger_wrapper.NewLoggerManager(cfg),
		passkeyCeremony:    ceremony.NewStore(),
		starts:             newClientStarts(),
	}, repo
}

func newClient(t *testing.T, w whatsmeowService) *whatsmeow.Client {
	t.Helper()
	container, err := sharedContainer(w)
	if err != nil {
		t.Fatal(err)
	}
	return whatsmeow.NewClient(container.NewDevice(), nil)
}

func setRetryInterval(t *testing.T, d time.Duration) {
	t.Helper()
	previous := pairingRetryInterval
	pairingRetryInterval = d
	t.Cleanup(func() { pairingRetryInterval = previous })
}

func TestFailedPairingConnectionIsNotLeftRegistered(t *testing.T) {
	w, repo := newTestService(t)
	repo.instance.Qrcode = "codigo antigo"
	instance, _ := repo.GetInstanceByID(testInstance)

	w.StartClient(&ClientData{Instance: instance, IsProxy: true}) // volta porque a conexão falhou

	if w.clientPointer[testInstance] != nil || w.myClientPointer[testInstance] != nil {
		t.Fatal("o cliente que falhou continuou registrado")
	}
	if repo.qr() != "" {
		t.Fatal("o QR da sessão anterior continuou disponível")
	}
	if started, _ := w.EnsurePairingClient(testInstance); started {
		t.Fatal("tentou de novo antes do intervalo")
	}
	setRetryInterval(t, 0)
	started, err := w.EnsurePairingClient(testInstance)
	if err != nil || !started {
		t.Fatalf("não tentou de novo depois do intervalo: started=%v err=%v", started, err)
	}
	time.Sleep(500 * time.Millisecond)
}

func TestDisconnectedUnpairedClientIsReplaced(t *testing.T) {
	w, _ := newTestService(t)
	stale := newClient(t, w)
	w.clientPointer[testInstance] = stale
	w.killChannel[testInstance] = make(chan bool)

	started, err := w.EnsurePairingClient(testInstance)
	if err != nil || !started {
		t.Fatalf("started=%v err=%v", started, err)
	}
	time.Sleep(500 * time.Millisecond)
	if w.clientPointer[testInstance] == stale {
		t.Fatal("o cliente morto continuou registrado")
	}
}

func TestPairedClientIsLeftAlone(t *testing.T) {
	w, repo := newTestService(t)
	paired := newClient(t, w)
	jid := types.NewJID("550000000000", types.DefaultUserServer)
	paired.Store.ID = &jid
	w.clientPointer[testInstance] = paired
	setRetryInterval(t, 0)

	if started, err := w.EnsurePairingClient(testInstance); started || err != nil {
		t.Fatalf("mexeu num número pareado: started=%v err=%v", started, err)
	}
	if w.clientPointer[testInstance] != paired || repo.reads != 0 {
		t.Fatal("o cliente pareado foi alterado")
	}
}

func TestOnlyOneStartAtATime(t *testing.T) {
	setRetryInterval(t, 0)
	s := newClientStarts()
	done := s.begin(testInstance)
	if s.claim(testInstance) {
		t.Fatal("abriu outra com uma conexão em andamento")
	}
	if !s.claim("outra") {
		t.Fatal("uma instância não pode segurar a outra")
	}
	done()

	setRetryInterval(t, time.Minute)
	setAt := func(at time.Time) { s.last[testInstance].at = at }
	setAt(time.Now().Add(-2 * time.Minute))
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := 0
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.claim(testInstance) {
				mu.Lock()
				claimed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if claimed != 1 {
		t.Fatalf("%d aberturas simultâneas", claimed)
	}

	// Conexão pendurada não segura para sempre.
	s.begin(testInstance)
	setAt(time.Now().Add(-pairingConnectTimeout - time.Second))
	if !s.claim(testInstance) {
		t.Fatal("uma conexão pendurada travou a instância")
	}
}

func TestLoopEndsWhenClientIsReplacedOrRemoved(t *testing.T) {
	w, _ := newTestService(t)
	old, newer := newClient(t, w), newClient(t, w)

	run := func(kill chan bool) chan bool {
		w.clientPointer[testInstance] = old
		result := make(chan bool, 1)
		go func() { result <- w.waitForKill(testInstance, old, kill) }()
		time.Sleep(50 * time.Millisecond)
		return result
	}
	expect := func(name string, result chan bool, want bool) {
		t.Helper()
		select {
		case got := <-result:
			if got != want {
				t.Fatalf("%s: reiniciar=%v", name, got)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: o laço não terminou", name)
		}
	}

	kill := make(chan bool)
	result := run(kill)
	kill <- true
	expect("sinal", result, true)

	result = run(make(chan bool))
	w.clientPointer[testInstance] = newer
	expect("substituído", result, false)

	result = run(make(chan bool))
	delete(w.clientPointer, testInstance)
	expect("removido", result, false)
}

func TestSupersededClientDoesNotTouchTheNewOne(t *testing.T) {
	w, repo := newTestService(t)
	newer := newClient(t, w)
	w.clientPointer[testInstance] = newer
	repo.instance.Qrcode = "codigo do novo"
	old := &MyClient{
		userID: testInstance, WAClient: newClient(t, w), clientPointer: w.clientPointer, kill: make(chan bool),
		service: &w, Instance: &instance_model.Instance{Id: testInstance}, instanceRepository: repo, config: w.config,
		loggerWrapper: w.loggerWrapper, userInfoCache: w.userInfoCache,
	}

	old.handleQRCodes([]string{"codigo do antigo"})
	old.myEventHandler(&events.Disconnected{})
	time.Sleep(300 * time.Millisecond)

	if repo.qr() != "codigo do novo" {
		t.Fatal("o cliente antigo trocou o QR do novo")
	}
	if w.clientPointer[testInstance] != newer {
		t.Fatal("a queda do cliente antigo derrubou o novo")
	}
}
