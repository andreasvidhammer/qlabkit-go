package qlab

import "sync"

// dispatcher runs callbacks one at a time, in the order posted, without
// making the poster wait. Its goroutine exists only while there is work.
type dispatcher struct {
	mu      sync.Mutex
	queue   []func()
	running bool
	closed  bool
}

// post queues f. After the last one, everything posted is ignored.
func (d *dispatcher) post(f func(), last bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	d.closed = last
	d.queue = append(d.queue, f)
	if !d.running {
		d.running = true
		go d.drain()
	}
}

func (d *dispatcher) drain() {
	for f := d.next(); f != nil; f = d.next() {
		f()
	}
}

func (d *dispatcher) next() func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.queue) == 0 {
		d.running, d.queue = false, nil
		return nil
	}
	f := d.queue[0]
	d.queue[0] = nil // or the array behind the queue keeps f's message in memory
	d.queue = d.queue[1:]
	return f
}
