package orcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

const (
	sdkName = "go"
	// sdkVersion is set by release-please.
	sdkVersion = "0.2.3" // x-release-please-version

	// protocolVersion is what this SDK's workflow code can do: handle a
	// request to cancel, and mark a failure non-retryable only when the code
	// raised it so.
	protocolVersion = 2

	defaultServerURL   = "http://localhost:50051"
	defaultNamespace   = "default"
	defaultConcurrency = 100
	defaultPollers     = 4
	defaultMaxSessions = 10
	defaultGraceTime   = 30 * time.Second

	// settleTime is how long a stopping worker waits for tasks whose context
	// it has ended.
	settleTime = 5 * time.Second
)

// TLSConfig is TLS beyond what an https URL gives by itself.
type TLSConfig struct {
	// CACert is the authority to verify the engine against, as PEM. The
	// default is the system's.
	CACert []byte
	// ClientCert and ClientKey identify this side, as PEM, for mutual TLS.
	ClientCert, ClientKey []byte
	// DomainName is the name in the engine's certificate, when it is not the
	// URL's host.
	DomainName string
}

func (c *TLSConfig) options() *host.Tls {
	if c == nil {
		return nil
	}
	return &host.Tls{CaCert: c.CACert, ClientCert: c.ClientCert, ClientKey: c.ClientKey, DomainName: c.DomainName}
}

// WorkerBuilder sets up a Worker. Make one with NewWorkerBuilder.
type WorkerBuilder struct {
	options   *host.HostOptions
	logger    *slog.Logger
	workflows []AnyWorkflow
	tasks     []AnyTask
	actors    []*ActorDef
	limited   bool

	// liveRunsProblem is what is wrong with ORCHER_MAX_LIVE_RUNS, for as long
	// as the code gives no number itself.
	liveRunsProblem error
	noAPIKey        bool

	plugins      map[string]bool
	pluginTasks  []*taskDefinition
	interceptors []Interceptor
	encryption   *Encryption
	compression  Compression

	problems []error
}

// NewWorkerBuilder sets up a worker for every workflow and task the program
// defines:
//
//	worker, err := orcher.NewWorkerBuilder().
//		TaskQueue("orders").
//		Build(ctx)
//
// What the code does not set comes from the environment variables
// ORCHER_SERVER_URL, ORCHER_NAMESPACE, ORCHER_API_KEY, ORCHER_MAX_LIVE_RUNS and
// ORCHER_VERSION_ID, and then from the defaults.
//
// A package that nothing else in the program imports is not part of it. Import
// it for its definitions alone with import _ "shop/orders".
func NewWorkerBuilder() *WorkerBuilder {
	liveRuns, problem := environmentLiveRuns()
	return &WorkerBuilder{
		logger:          slog.Default(),
		liveRunsProblem: problem,
		options: &host.HostOptions{
			Connection:                   &host.ConnectOptions{Url: orServerURL(""), Namespace: orNamespace(""), ApiKey: apiKey("", false)},
			VersionId:                    fromEnvironment(versionIDVariable),
			MaxLiveRuns:                  liveRuns,
			MaxConcurrentWorkflows:       defaultConcurrency,
			MaxConcurrentTasks:           defaultConcurrency,
			WorkflowPollers:              defaultPollers,
			TaskPollers:                  defaultPollers,
			ActorPollers:                 defaultPollers,
			MaxConcurrentActorOperations: defaultConcurrency,
			MaxSessions:                  defaultMaxSessions,
			ShutdownGrace:                durationpb.New(defaultGraceTime),
			Transport:                    host.Transport_TRANSPORT_STREAM,
		},
	}
}

// ServerURL is where the engine is. The default is the environment variable
// ORCHER_SERVER_URL, or else http://localhost:50051.
func (b *WorkerBuilder) ServerURL(url string) *WorkerBuilder {
	b.options.Connection.Url = orServerURL(url)
	return b
}

// Namespace is the namespace the worker serves. The default is the environment
// variable ORCHER_NAMESPACE, or else "default".
func (b *WorkerBuilder) Namespace(namespace string) *WorkerBuilder {
	b.options.Connection.Namespace = orNamespace(namespace)
	return b
}

// TaskQueue is the queue the worker takes its work from. It is required.
func (b *WorkerBuilder) TaskQueue(queue string) *WorkerBuilder {
	b.options.TaskQueue = queue
	return b
}

// APIKey is sent with every call to the engine. The default is the environment
// variable ORCHER_API_KEY, or else none. To another machine it is sent only over
// https, unless the environment variable ORCHER_ALLOW_PLAINTEXT_CREDENTIALS is
// true when the program starts.
func (b *WorkerBuilder) APIKey(key string) *WorkerBuilder {
	if key != "" {
		b.noAPIKey = false
	}
	b.options.Connection.ApiKey = apiKey(key, b.noAPIKey)
	return b
}

// NoAPIKey sends no key, also when ORCHER_API_KEY is set. A program that uses a
// second engine needs it, to keep the first one's key from that engine.
func (b *WorkerBuilder) NoAPIKey() *WorkerBuilder {
	b.noAPIKey = true
	b.options.Connection.ApiKey = ""
	return b
}

// OrganizationID names the organization, for an engine that serves several.
func (b *WorkerBuilder) OrganizationID(id string) *WorkerBuilder {
	b.options.Connection.OrganizationId = id
	return b
}

// TLS is TLS beyond what an https URL gives by itself.
func (b *WorkerBuilder) TLS(config TLSConfig) *WorkerBuilder {
	b.options.Connection.Tls = config.options()
	return b
}

// Encryption encrypts payloads, with the same key as the clients.
func (b *WorkerBuilder) Encryption(encryption *Encryption) *WorkerBuilder {
	b.encryption = encryption
	return b
}

// Compression compresses payloads, in the same way as the clients.
func (b *WorkerBuilder) Compression(compression Compression) *WorkerBuilder {
	b.compression = compression
	return b
}

// Identity is the worker's name as the engine shows it. The default is made
// from the host's name and the process id.
func (b *WorkerBuilder) Identity(identity string) *WorkerBuilder {
	b.options.Identity = identity
	return b
}

// VersionID is the release this code belongs to. The default is the
// environment's ORCHER_VERSION_ID.
func (b *WorkerBuilder) VersionID(id string) *WorkerBuilder {
	b.options.VersionId = id
	return b
}

// count checks a setting that must be at least least.
func (b *WorkerBuilder) count(name string, n, least int) uint32 {
	if n < least {
		b.problems = append(b.problems, fmt.Errorf("%s must be at least %d, got %d", name, least, n))
		return 0
	}
	return uint32(n)
}

// MaxConcurrentWorkflows is how many workflows the worker runs at once. The
// default is 100. A workflow that waits is not running.
func (b *WorkerBuilder) MaxConcurrentWorkflows(n int) *WorkerBuilder {
	b.options.MaxConcurrentWorkflows = b.count("MaxConcurrentWorkflows", n, 1)
	return b
}

// MaxConcurrentTasks is how many tasks the worker runs at once. The default is
// 100.
func (b *WorkerBuilder) MaxConcurrentTasks(n int) *WorkerBuilder {
	b.options.MaxConcurrentTasks = b.count("MaxConcurrentTasks", n, 1)
	return b
}

// MaxConcurrentActorOperations is how many operations on actors the worker
// runs at once. The default is 100.
func (b *WorkerBuilder) MaxConcurrentActorOperations(n int) *WorkerBuilder {
	b.options.MaxConcurrentActorOperations = b.count("MaxConcurrentActorOperations", n, 1)
	return b
}

// MaxSessions is how many sessions the worker holds at once. The default is
// 10. See WorkflowContext.CreateSession.
func (b *WorkerBuilder) MaxSessions(n int) *WorkerBuilder {
	b.options.MaxSessions = b.count("MaxSessions", n, 1)
	return b
}

// WorkflowPollerCount is how many requests for workflows are open at once when
// the worker polls. The default is 4.
func (b *WorkerBuilder) WorkflowPollerCount(n int) *WorkerBuilder {
	b.options.WorkflowPollers = b.count("WorkflowPollerCount", n, 1)
	return b
}

// TaskPollerCount is how many requests for tasks are open at once when the
// worker polls. The default is 4.
func (b *WorkerBuilder) TaskPollerCount(n int) *WorkerBuilder {
	b.options.TaskPollers = b.count("TaskPollerCount", n, 1)
	return b
}

// ActorPollerCount is how many requests for operations on actors are open at
// once when the worker polls. The default is 4.
func (b *WorkerBuilder) ActorPollerCount(n int) *WorkerBuilder {
	b.options.ActorPollers = b.count("ActorPollerCount", n, 1)
	return b
}

// MaxLiveRuns is how many workflow runs keep their code in memory while they
// wait, so that it goes on from there and is not replayed from the start. It
// saves work for long runs, at the cost of what the code holds in memory. The
// default is the environment variable ORCHER_MAX_LIVE_RUNS, or else 0.
func (b *WorkerBuilder) MaxLiveRuns(n int) *WorkerBuilder {
	b.options.MaxLiveRuns = b.count("MaxLiveRuns", n, 0)
	b.liveRunsProblem = nil
	return b
}

// Transport is how a worker gets its work from the engine. The zero value is
// TransportStream.
type Transport int

const (
	// TransportStream holds one stream open, on which the engine sends work as
	// the worker has room for it, and the worker its results and heartbeats.
	// With an engine that does not serve the stream, the worker polls. It is
	// the default.
	TransportStream Transport = iota
	// TransportPoll asks the engine for work, with several requests held open
	// at once.
	TransportPoll
)

// Transport is how the worker gets its work. The default is TransportStream.
func (b *WorkerBuilder) Transport(transport Transport) *WorkerBuilder {
	switch transport {
	case TransportPoll:
		b.options.Transport = host.Transport_TRANSPORT_POLL
	case TransportStream:
		b.options.Transport = host.Transport_TRANSPORT_STREAM
	default:
		b.problems = append(b.problems, fmt.Errorf("Transport must be TransportPoll or TransportStream, got %d", transport))
	}
	return b
}

// ShutdownGraceTime is how long a stopping worker lets running work finish.
// The default is 30 seconds.
func (b *WorkerBuilder) ShutdownGraceTime(d time.Duration) *WorkerBuilder {
	if d < 0 {
		b.problems = append(b.problems, fmt.Errorf("ShutdownGraceTime must not be negative, got %v", d))
	}
	b.options.ShutdownGrace = durationpb.New(d)
	return b
}

// Logger is where the worker logs. The default is slog.Default().
//
// The Rust core that connects to the engine logs there too, warnings and
// errors, or more if the logger takes debug lines. A program has one core: when
// several workers run, its lines go to the logger of the one that started last,
// and with none running to slog.Default().
func (b *WorkerBuilder) Logger(logger *slog.Logger) *WorkerBuilder {
	b.logger = logger
	return b
}

// Workflows limits the worker to what is listed here, in Tasks and in Actors, for a program that runs several workers.
func (b *WorkerBuilder) Workflows(workflows ...AnyWorkflow) *WorkerBuilder {
	b.workflows, b.limited = append(b.workflows, workflows...), true
	return b
}

// Tasks limits the worker to what is listed here, in Workflows and in Actors.
func (b *WorkerBuilder) Tasks(tasks ...AnyTask) *WorkerBuilder {
	b.tasks, b.limited = append(b.tasks, tasks...), true
	return b
}

// Actors limits the worker to what is listed here, in Workflows and in Tasks.
func (b *WorkerBuilder) Actors(actors ...*ActorDef) *WorkerBuilder {
	b.actors, b.limited = append(b.actors, actors...), true
	return b
}

// Build makes the worker. It fails when the settings or the definitions are
// not valid, and says everything that is wrong with them.
func (b *WorkerBuilder) Build(ctx context.Context) (*Worker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	workflows, tasks, actors := definitions.all()
	// Those with no function are run by another program.
	workflows = slices.DeleteFunc(workflows, func(d *workflowDefinition) bool { return d.run == nil })
	tasks = slices.DeleteFunc(tasks, func(d *taskDefinition) bool { return d.run == nil })
	actors = slices.DeleteFunc(actors, func(d *ActorDef) bool { return len(d.runs()) == 0 })
	if b.limited {
		workflows, tasks, actors = nil, nil, nil
		for _, w := range b.workflows {
			if d := w.workflowDefinition(); !slices.Contains(workflows, d) {
				workflows = append(workflows, d)
			}
		}
		for _, t := range b.tasks {
			if d := t.taskDefinition(); !slices.Contains(tasks, d) {
				tasks = append(tasks, d)
			}
		}
		for _, d := range b.actors {
			if !slices.Contains(actors, d) {
				actors = append(actors, d)
			}
		}
	}

	tasks = append(tasks, b.pluginTasks...)

	problems := slices.Clone(b.problems)
	seal, err := payloadSeal(b.encryption, b.compression)
	if err != nil {
		problems = append(problems, err)
	}
	if b.liveRunsProblem != nil {
		problems = append(problems, b.liveRunsProblem)
	}
	if b.options.TaskQueue == "" {
		problems = append(problems, errors.New("a worker needs a TaskQueue"))
	}
	if len(workflows)+len(tasks)+len(actors) == 0 {
		problems = append(problems, errors.New("there is nothing to run: the program defines no workflow, no task and no actor. "+
			`A package that is not imported is not part of it; import it with import _ "path/of/package"`))
	}
	options := proto.CloneOf(b.options)
	options.Connection.PayloadSeal = seal
	queries, updates := definitions.handlers()
	sites := make(map[string]string)
	check := func(what, name, site string, runs bool) {
		switch first := sites[what+name]; {
		case name == "":
			problems = append(problems, fmt.Errorf("the %s defined at %s has no name", what, site))
		case !runs:
			problems = append(problems, fmt.Errorf("%s %q, defined at %s, has no function", what, name, site))
		case first != "":
			problems = append(problems, fmt.Errorf("%s %q is defined twice, at %s and at %s", what, name, first, site))
		}
		sites[what+name] = site
	}
	for _, d := range workflows {
		check("workflow", d.name, d.site, d.run != nil)
		options.WorkflowTypes = append(options.WorkflowTypes, d.name)
	}
	for _, d := range tasks {
		check("task", d.name, d.site, d.run != nil)
		options.TaskTypes = append(options.TaskTypes, d.name)
	}
	for _, d := range actors {
		operations := d.runs()
		check("actor", d.name, d.site, len(operations) > 0)
		for _, o := range operations {
			check("operation", d.name+"."+o.name, o.site, o.name != "")
			options.ActorHandlers = append(options.ActorHandlers, &host.ActorHandler{ActorName: d.name, Operation: o.name, Mode: o.mode})
		}
	}
	// One with no function is answered by the workflows that register one.
	for _, d := range queries {
		check("query", d.name, d.site, true)
	}
	for _, d := range updates {
		check("update", d.name, d.site, true)
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("orcher: the worker cannot start: %w", errors.Join(problems...))
	}

	library, err := coreLibrary()
	if err != nil {
		return nil, err
	}
	options.SdkName, options.SdkVersion = sdkName, sdkVersion
	options.ProtocolVersion = protocolVersion
	options.StepIds = []kernel.StepIdScheme{kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL}
	options.KernelHoldsLiveRuns = options.MaxLiveRuns > 0
	options.VerifyActivations = true
	return &Worker{
		library:      library,
		options:      options,
		log:          b.logger,
		workflows:    workflows,
		tasks:        tasks,
		queries:      queries,
		updates:      updates,
		actors:       actors,
		pluginTasks:  slices.Clone(b.pluginTasks),
		interceptors: slices.Clone(b.interceptors),
		stopping:     make(chan struct{}),
		stopped:      make(chan struct{}),
	}, nil
}

// Worker runs workflows and tasks.
type Worker struct {
	library      *core.API
	options      *host.HostOptions
	log          *slog.Logger
	workflows    []*workflowDefinition
	tasks        []*taskDefinition
	actors       []*ActorDef
	queries      []*handlerDefinition
	updates      []*handlerDefinition
	pluginTasks  []*taskDefinition
	interceptors []Interceptor

	mu        sync.Mutex
	instances []any
	running   bool

	wire wireReader

	stopOnce sync.Once
	stopping chan struct{}
	stopped  chan struct{}
}

// RegisterTaskInstance gives the worker the value to call a type's tasks on,
// those defined with TaskMethod. It is called before Run.
func (w *Worker) RegisterTaskInstance(instance any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running {
		return errors.New("orcher: RegisterTaskInstance was called after Run")
	}
	given := reflect.TypeOf(instance)
	if given == nil {
		return errors.New("orcher: RegisterTaskInstance was given nil")
	}
	for _, other := range w.instances {
		if reflect.TypeOf(other) == given {
			return fmt.Errorf("orcher: the worker already has a %v", given)
		}
	}
	used := false
	for _, d := range w.tasks {
		used = used || d.receiver != nil && given.AssignableTo(d.receiver)
	}
	if !used {
		return fmt.Errorf("orcher: no task of this worker is a method of %v", given)
	}
	w.instances = append(w.instances, instance)
	return nil
}

// receivers is the value each task that is a method is called on.
func (w *Worker) receivers() (map[string]any, error) {
	receivers := make(map[string]any)
	var problems []error
	for _, d := range w.tasks {
		if d.receiver == nil {
			continue
		}
		for _, instance := range w.instances {
			if reflect.TypeOf(instance).AssignableTo(d.receiver) {
				receivers[d.name] = instance
				break
			}
		}
		if receivers[d.name] == nil {
			problems = append(problems, fmt.Errorf("task %q is a method of %v; give the worker one with RegisterTaskInstance", d.name, d.receiver))
		}
	}
	return receivers, errors.Join(problems...)
}

// Run takes work and runs it until ctx ends or Shutdown is called, then stops:
// it takes no more, and lets what is running finish within the grace time. It
// returns nil after a stop that was asked for.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return errors.New("orcher: the worker was already run; build another")
	}
	receivers, err := w.receivers()
	if err != nil {
		w.mu.Unlock()
		return fmt.Errorf("orcher: the worker cannot start: %w", err)
	}
	w.running = true
	w.mu.Unlock()
	defer close(w.stopped)

	options, err := proto.Marshal(w.options)
	if err != nil {
		return err
	}
	defer coreLogs.add(w.library, w.log)()
	running, err := w.library.StartHost(ctx, options)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return coreFailure(err)
	}
	w.wire.start(running)
	actorNames := make([]string, len(w.actors))
	for i, d := range w.actors {
		actorNames[i] = d.name
	}
	w.log.Info("worker started", "task_queue", w.options.TaskQueue,
		"workflows", w.options.WorkflowTypes, "tasks", w.options.TaskTypes, "actors", actorNames)

	// Tasks go on after ctx ends, for the grace time.
	work, giveUp := context.WithCancel(context.WithoutCancel(ctx))
	defer giveUp()
	setup := workflowSetup{
		within:      arounds(w.interceptors, Interceptor.aroundWorkflow),
		pluginTasks: make(map[string]*taskDefinition, len(w.pluginTasks)),
	}
	for _, d := range w.pluginTasks {
		setup.pluginTasks[d.name] = d
	}
	workflows := newWorkflowRunner(w.workflows, w.queries, w.updates, setup, w.log)
	workflows.Checkpoint = func(progress *kernel.RunActivationResult) {
		data, err := proto.Marshal(progress)
		if err == nil {
			err = running.Checkpoint(data)
		}
		if err != nil {
			// It is recorded with the activation's answer all the same.
			w.log.Debug("a step's value was not recorded early", "error", coreFailure(err))
		}
	}
	tasks := &tasksRunner{
		tasks:     make(map[string]*taskDefinition, len(w.tasks)),
		receivers: receivers,
		host:      running,
		log:       w.log,
		within:    arounds(w.interceptors, Interceptor.aroundTask),
	}
	for _, d := range w.tasks {
		tasks.tasks[d.name] = d
	}

	actors := newActorsRunner(w.actors, running, w.log)
	actors.within = arounds(w.interceptors, Interceptor.aroundOperation)

	var pulls, handlers sync.WaitGroup
	if len(w.workflows) > 0 {
		pulls.Go(func() {
			w.pull(&handlers, w.options.MaxConcurrentWorkflows, running.NextActivation, func(data []byte) error {
				var activation kernel.RunActivation
				if err := proto.Unmarshal(data, &activation); err != nil {
					return err
				}
				result, err := proto.Marshal(workflows.Answer(&activation))
				if err != nil {
					return err
				}
				return running.CompleteActivation(result)
			})
		})
	}
	if len(w.tasks) > 0 {
		pulls.Go(func() {
			w.pull(&handlers, w.options.MaxConcurrentTasks, running.NextTask, func(data []byte) error {
				var assignment host.TaskAssignment
				if err := proto.Unmarshal(data, &assignment); err != nil {
					return err
				}
				outcome, err := proto.Marshal(tasks.run(work, &assignment))
				if err != nil {
					return err
				}
				return running.CompleteTask(outcome)
			})
		})
	}

	if len(w.actors) > 0 {
		pulls.Go(func() {
			w.pull(&handlers, w.options.MaxConcurrentActorOperations, running.NextActorOperation, func(data []byte) error {
				var operation host.ActorOperation
				if err := proto.Unmarshal(data, &operation); err != nil {
					return err
				}
				result, err := proto.Marshal(actors.run(work, &operation))
				if err != nil {
					return err
				}
				return running.CompleteActorOperation(result)
			})
		})
	}

	select {
	case <-ctx.Done():
	case <-w.stopping:
	}
	w.log.Info("worker stopping", "task_queue", w.options.TaskQueue)
	err = running.Shutdown()
	pulls.Wait()
	giveUp()
	settled := make(chan struct{})
	go func() {
		handlers.Wait()
		tasks.watches.Wait()
		workflows.DropAll()
		w.wire.stop()
		running.Free()
		close(settled)
	}()
	select {
	case <-settled:
	case <-time.After(settleTime):
		w.log.Warn("the worker stopped while tasks were still running; they do not stop when their context ends")
	}
	if err != nil {
		return coreFailure(err)
	}
	w.log.Info("worker stopped", "task_queue", w.options.TaskQueue)
	return nil
}

// pull takes work with next, as much at once as limit, and handles each piece
// on its own goroutine, until the host has stopped.
func (w *Worker) pull(handlers *sync.WaitGroup, limit uint32, next func() ([]byte, error), handle func([]byte) error) {
	slots := make(chan struct{}, limit)
	for {
		slots <- struct{}{}
		data, err := next()
		if errors.Is(err, core.ErrEnded) {
			return
		}
		if err != nil {
			w.log.Error("taking work failed", "error", coreFailure(err))
			<-slots
			time.Sleep(time.Second)
			continue
		}
		handlers.Go(func() {
			defer func() { <-slots }()
			if err := handle(data); err != nil {
				w.log.Error("handing work back failed", "error", coreFailure(err))
			}
		})
	}
}

// Shutdown stops the worker as Run's ctx ending does, and waits until it has
// stopped or ctx ends.
func (w *Worker) Shutdown(ctx context.Context) error {
	w.stopOnce.Do(func() { close(w.stopping) })
	w.mu.Lock()
	running := w.running
	w.mu.Unlock()
	if !running {
		return nil
	}
	select {
	case <-w.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// definitions is every workflow, task, actor, query and update the program defines. A definition
// registers itself when it is made, which for a package's variables is before
// main runs, and a worker runs all of them unless it is given a list.
var definitions registry

type registry struct {
	mu        sync.Mutex
	workflows []*workflowDefinition
	tasks     []*taskDefinition
	actors    []*ActorDef
	queries   []*handlerDefinition
	updates   []*handlerDefinition
}

func (r *registry) addWorkflow(d *workflowDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workflows = append(r.workflows, d)
}

func (r *registry) addTask(d *taskDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks = append(r.tasks, d)
}

func (r *registry) addActor(d *ActorDef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.actors = append(r.actors, d)
}

func (r *registry) all() ([]*workflowDefinition, []*taskDefinition, []*ActorDef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.workflows), slices.Clone(r.tasks), slices.Clone(r.actors)
}

func (r *registry) addHandler(list *[]*handlerDefinition, d *handlerDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	*list = append(*list, d)
}

func (r *registry) handlers() (queries, updates []*handlerDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append(queries, r.queries...), append(updates, r.updates...)
}
