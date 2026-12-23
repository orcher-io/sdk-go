package orcher

import (
	"errors"
	"fmt"
)

// Plugin adds to what a worker runs, such as the tasks through which a
// workflow uses an AI framework. Give it to a worker with WorkerBuilder.Plugin.
//
// A plugin's package defines its tasks with no function, for workflows to
// call, and the plugin gives a worker the functions:
//
//	var Generate = orcher.Task[Prompt, Answer]("ai.generate", nil)
//
//	func (p *Models) Name() string { return "ai" }
//
//	func (p *Models) Setup(setup *orcher.PluginSetup) error {
//		setup.Task(Generate, p.generate).Timeout(p.Timeout)
//		return nil
//	}
//
// So the plugin holds its own settings, and two workers in one program can have
// it with different ones.
type Plugin interface {
	// Name is the plugin's name. A worker has one plugin of each name.
	Name() string
	// Setup adds what the plugin has to a worker.
	Setup(setup *PluginSetup) error
}

// PluginSetup is where a Plugin adds what it has to a worker.
type PluginSetup struct {
	tasks        []*taskDefinition
	interceptors []Interceptor
	problems     []error
}

// Task has the worker run a task with f. The options chained onto what it
// returns are the task's defaults when a workflow on this worker calls it. They
// take the place of those the task was defined with, and those chained onto the
// call take theirs.
func (s *PluginSetup) Task[I, O any](task *TaskDef[I, O], f func(TaskContext, I) (O, error)) *TaskDef[I, O] {
	d := *task.definition
	d.site, d.receiver = callSite(), nil
	if f == nil {
		s.problems = append(s.problems, fmt.Errorf("task %q was given no function", d.name))
	} else {
		d.run = taskRunner(d.name, func(_ any, ctx TaskContext, input I) (O, error) { return f(ctx, input) })
	}
	s.tasks = append(s.tasks, &d)
	return &TaskDef[I, O]{&d}
}

// Interceptor wraps everything the worker runs. See WorkerBuilder.Interceptor.
func (s *PluginSetup) Interceptor(interceptor Interceptor) {
	s.interceptors = append(s.interceptors, interceptor)
}

// Plugin adds a plugin to the worker. Plugins are added in the order of these
// calls, so an earlier one's interceptors wrap those of a later one.
func (b *WorkerBuilder) Plugin(plugin Plugin) *WorkerBuilder {
	if plugin == nil {
		b.problems = append(b.problems, errors.New("Plugin was given nil"))
		return b
	}
	name := plugin.Name()
	if b.plugins[name] {
		b.problems = append(b.problems, fmt.Errorf("plugin %q was added twice", name))
		return b
	}
	if b.plugins == nil {
		b.plugins = make(map[string]bool)
	}
	b.plugins[name] = true
	setup := &PluginSetup{}
	err := plugin.Setup(setup)
	if err = errors.Join(append(setup.problems, err)...); err != nil {
		b.problems = append(b.problems, fmt.Errorf("plugin %q: %w", name, err))
	}
	b.pluginTasks = append(b.pluginTasks, setup.tasks...)
	b.interceptors = append(b.interceptors, setup.interceptors...)
	return b
}

// Interceptor wraps everything the worker runs. It can be called several times:
// the first interceptor added is outermost, and those of plugins are added
// where Plugin is called.
func (b *WorkerBuilder) Interceptor(interceptor Interceptor) *WorkerBuilder {
	b.interceptors = append(b.interceptors, interceptor)
	return b
}
