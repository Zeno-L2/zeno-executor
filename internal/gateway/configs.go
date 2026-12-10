package gateway

import (
	"errors"
	"fmt"
	"math"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
)

// errConfigRefused marks Settlement state the gateway cannot bound a
// batch's records by: a domain runtimeConfig that does not decode, or
// no domain record at a height above one that held it. It rests on
// proven state, so it is permanent.
var errConfigRefused = errors.New("the domain's runtimeConfig history is refused")

// configChange is a runtimeConfig change that completed in one
// momentum. The domain's inputs below ordinal from ran under before,
// those from ordinal to under after, and those in [from, to), which
// Settlement admitted in that momentum, under before up to one split
// point and under after from it.
type configChange struct {
	from, to      uint64
	before, after codec.RuntimeConfig
}

// configTimeline is the runtimeConfig of every input the domain
// admitted from ordinal first through height hi: base until the first
// change, then each change in order. top is the config at hi.
type configTimeline struct {
	first, hi uint64
	base, top codec.RuntimeConfig
	changes   []configChange
}

// recordConfigs gives each record of one batch its runtimeConfig: the
// record at index i is the input at ordinal first+i.
type recordConfigs struct {
	tl    *configTimeline
	first uint64
}

// configOf returns the runtimeConfig of the input at ordinal o. An
// input in a change's momentum may sit under either config: it then
// returns both, and run is the index of the change. Any other input
// returns its config twice and run -1.
func (tl *configTimeline) configOf(o uint64) (before, after codec.RuntimeConfig, run int) {
	cfg := tl.base
	for k, ch := range tl.changes {
		switch {
		case o >= ch.to:
			cfg = ch.after
		case o >= ch.from:
			return ch.before, ch.after, k
		default:
			return cfg, cfg, -1
		}
	}
	return cfg, cfg, -1
}

// of returns the configs of the record at index i of the batch.
func (rc recordConfigs) of(i int) (before, after codec.RuntimeConfig, run int) {
	return rc.tl.configOf(rc.first + uint64(i))
}

// wide returns the widest config any ordinal a batch can hold may have
// run under.
func (rc recordConfigs) wide() codec.RuntimeConfig {
	before, after, _ := rc.of(0)
	w := widen(before, after)
	for i := 1; i < codec.MaxBatchInputs; i++ {
		before, after, _ = rc.of(i)
		w = widen(w, widen(before, after))
	}
	return w
}

// widen returns the field-wise larger of a and b. The bundle and result
// decodes read no StorageFees, so it keeps a's.
func widen(a, b codec.RuntimeConfig) codec.RuntimeConfig {
	return codec.RuntimeConfig{
		MaxCallPayload:        max(a.MaxCallPayload, b.MaxCallPayload),
		MaxInputGas:           max(a.MaxInputGas, b.MaxInputGas),
		MaxReturnData:         max(a.MaxReturnData, b.MaxReturnData),
		MaxExecutionResult:    max(a.MaxExecutionResult, b.MaxExecutionResult),
		MaxStateValueSize:     max(a.MaxStateValueSize, b.MaxStateValueSize),
		MaxEventsPerExecution: max(a.MaxEventsPerExecution, b.MaxEventsPerExecution),
		MaxEventDataSize:      max(a.MaxEventDataSize, b.MaxEventDataSize),
		MaxTopicsPerEvent:     max(a.MaxTopicsPerEvent, b.MaxTopicsPerEvent),
		MaxOutboxPerExecution: max(a.MaxOutboxPerExecution, b.MaxOutboxPerExecution),
		MaxChunkedPayload:     max(a.MaxChunkedPayload, b.MaxChunkedPayload),
		StorageFees:           a.StorageFees,
	}
}

// recordFits checks rec against cfg: its input data length, then its
// bundle record and its execution result under cfg's bounds.
func recordFits(rec codec.BundleInputRecord, cfg codec.RuntimeConfig) error {
	if len(rec.InputData) < 33 {
		return fmt.Errorf("input data is %d bytes, shorter than its kind and send hash", len(rec.InputData))
	}
	if n, most := len(rec.InputData), maxInputData(rec.InputData[0], cfg); n > most {
		return fmt.Errorf("input data is %d bytes, longer than the %d bytes of the longest canonical input of kind %d", n, most, rec.InputData[0])
	}
	enc, err := codec.EncodeBundle([]codec.BundleInputRecord{rec}, cfg)
	if err != nil {
		return fmt.Errorf("does not decode under its input's runtimeConfig: %v", err)
	}
	if _, err := codec.DecodeBundleBounded(enc, cfg, uint32(min(maxBundleInput(cfg), math.MaxUint32)), cfg.MaxExecutionResult); err != nil {
		return fmt.Errorf("does not decode under its input's runtimeConfig: %v", err)
	}
	if _, err := codec.DecodeExecutionResult(rec.ExecutionResult, cfg); err != nil {
		return fmt.Errorf("execution result does not decode: %v", err)
	}
	return nil
}

// pick returns each record's runtimeConfig. A record whose config is
// unambiguous and not the widest must fit it. The records of one change
// momentum take the least split at which every record from it fits the
// new config and every record before it fits the old one.
func (rc recordConfigs) pick(records []codec.BundleInputRecord) ([]codec.RuntimeConfig, error) {
	wide := rc.wide()
	out := make([]codec.RuntimeConfig, len(records))
	for i := 0; i < len(records); {
		before, after, run := rc.of(i)
		if run < 0 {
			if before != wide {
				if err := recordFits(records[i], before); err != nil {
					return nil, fmt.Errorf("record %d: %v", i, err)
				}
			}
			out[i] = before
			i++
			continue
		}
		j := i + 1
		for j < len(records) {
			if _, _, r := rc.of(j); r != run {
				break
			}
			j++
		}
		k := j
		for k > i && recordFits(records[k-1], after) == nil {
			k--
		}
		for m := i; m < k; m++ {
			if err := recordFits(records[m], before); err != nil {
				return nil, fmt.Errorf("record %d fits neither runtimeConfig its input could have run under in Settlement's order: %v", m, err)
			}
			out[m] = before
		}
		for m := k; m < j; m++ {
			out[m] = after
		}
		i = j
	}
	return out, nil
}

// configsFor returns the configs of the records of the batch whose
// first input is ordinal start, over a timeline that reaches height
// top. It builds the timeline when the engine has none or the batch
// starts below it, and extends it when top is above its end. A failed
// build leaves the engine's timeline as it was. A failed extension
// keeps the steps it finished.
func (c *Chain) configsFor(p *poll, start, top uint64) (recordConfigs, error) {
	if c.configs == nil || start < c.configs.first {
		tl, err := c.buildConfigs(p, start, top)
		if err != nil {
			return recordConfigs{}, err
		}
		c.configs = tl
	} else if top > c.configs.hi {
		if err := c.extendConfigs(p, c.configs, top); err != nil {
			return recordConfigs{}, err
		}
	}
	return recordConfigs{tl: c.configs, first: start}, nil
}

// buildConfigs reads the timeline of the inputs from ordinal start
// through height top, walking down from top in steps of c.cfgWindow
// heights until the counter at a step's low end is at or below start.
func (c *Chain) buildConfigs(p *poll, start, top uint64) (*configTimeline, error) {
	topCfg, _, ok, err := c.configAt(p, top)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("settlement: domain %d is not registered at height %d, which holds its inputs", c.cfg.DomainID, top)
	}
	var steps [][]configChange
	var base codec.RuntimeConfig
	var first uint64
	b, cb := top, topCfg
	for {
		if b <= 1 {
			base = cb
			break
		}
		a := uint64(1)
		if b > c.cfgWindow {
			a = b - c.cfgWindow
		}
		ca, va, ok, err := c.configAt(p, a)
		if err != nil {
			return nil, err
		}
		if !ok {
			r, cr, err := c.registeredIn(p, a, b, cb)
			if err != nil {
				return nil, err
			}
			if cr != cb {
				ch, err := c.changesIn(p, r, b, cr, cb)
				if err != nil {
					return nil, err
				}
				steps = append(steps, ch)
			}
			base = cr
			break
		}
		if ca != cb {
			ch, err := c.changesIn(p, a, b, ca, cb)
			if err != nil {
				return nil, err
			}
			steps = append(steps, ch)
		}
		if a == 1 {
			base = ca
			break
		}
		n, err := va.DomainInputCounter(c.cfg.DomainID)
		if err != nil {
			return nil, fmt.Errorf("settlement: the domain input counter at height %d: %w", a, err)
		}
		if n <= start {
			base, first = ca, n
			break
		}
		b, cb = a, ca
	}
	tl := &configTimeline{first: first, hi: top, base: base, top: topCfg}
	for i := len(steps) - 1; i >= 0; i-- {
		tl.changes = append(tl.changes, steps[i]...)
	}
	return tl, nil
}

// extendConfigs reads the timeline's changes above its end up to height
// top, walking up in steps of at most c.cfgWindow heights. Each
// finished step moves the timeline's end, so a failed extension keeps
// the steps it finished and the next one resumes above them.
func (c *Chain) extendConfigs(p *poll, tl *configTimeline, top uint64) error {
	b, cb := tl.hi, tl.top
	for b < top {
		nb := min(b+c.cfgWindow, top)
		cn, _, ok, err := c.configAt(p, nb)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: no domain record at height %d, above height %d, which held one", errConfigRefused, nb, b)
		}
		if cn != cb {
			ch, err := c.changesIn(p, b, nb, cb, cn)
			if err != nil {
				return err
			}
			tl.changes = append(tl.changes, ch...)
		}
		tl.hi, tl.top = nb, cn
		b, cb = nb, cn
	}
	return nil
}

// changesIn returns, in order, every change in (a, b] between ca at a
// and cb at b, which differ. It bisects, and splits at a midpoint
// config that is neither end, so every distinct config inside the span
// is found.
func (c *Chain) changesIn(p *poll, a, b uint64, ca, cb codec.RuntimeConfig) ([]configChange, error) {
	if b-a == 1 {
		from, err := c.counterAt(p, a)
		if err != nil {
			return nil, err
		}
		to, err := c.counterAt(p, b)
		if err != nil {
			return nil, err
		}
		return []configChange{{from: from, to: to, before: ca, after: cb}}, nil
	}
	m := a + (b-a)/2
	cm, _, ok, err := c.configAt(p, m)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: no domain record at height %d, above height %d, which held one", errConfigRefused, m, a)
	}
	switch cm {
	case ca:
		return c.changesIn(p, m, b, ca, cb)
	case cb:
		return c.changesIn(p, a, m, ca, cb)
	}
	left, err := c.changesIn(p, a, m, ca, cm)
	if err != nil {
		return nil, err
	}
	right, err := c.changesIn(p, m, b, cm, cb)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// registeredIn returns the least height in (a, b] that holds a domain
// record, and its config. The domain has no record at a and one at b,
// whose config is cb: it returns b and cb when no height below b holds
// a record.
func (c *Chain) registeredIn(p *poll, a, b uint64, cb codec.RuntimeConfig) (h uint64, cfg codec.RuntimeConfig, err error) {
	lo, hi := a, b
	cfg = cb
	for hi-lo > 1 {
		m := lo + (hi-lo)/2
		cm, _, ok, err := c.configAt(p, m)
		if err != nil {
			return 0, codec.RuntimeConfig{}, err
		}
		if ok {
			hi, cfg = m, cm
		} else {
			lo = m
		}
	}
	return hi, cfg, nil
}

// counterAt returns the domain's input counter at height h.
func (c *Chain) counterAt(p *poll, h uint64) (uint64, error) {
	v, err := c.viewAt(p, h)
	if err != nil {
		return 0, err
	}
	n, err := v.DomainInputCounter(c.cfg.DomainID)
	if err != nil {
		return 0, fmt.Errorf("settlement: the domain input counter at height %d: %w", h, err)
	}
	return n, nil
}

// configAt returns the domain's runtimeConfig at height h and the view
// it read it from. ok is false when the domain has no record there, or
// the momentum predates the StateRootSpork.
func (c *Chain) configAt(p *poll, h uint64) (cfg codec.RuntimeConfig, v SettlementView, ok bool, err error) {
	v, err = c.viewAt(p, h)
	if errors.Is(err, settlement.ErrNoStateRoot) {
		return cfg, nil, false, nil
	}
	if err != nil {
		return cfg, nil, false, err
	}
	rec, found, err := v.DomainRecord(c.cfg.DomainID)
	if err != nil {
		return cfg, nil, false, fmt.Errorf("settlement: the domain record at height %d: %w", h, err)
	}
	if !found {
		return cfg, nil, false, nil
	}
	cfg, err = codec.DecodeRuntimeConfig(rec.RuntimeConfig)
	if err != nil {
		return cfg, nil, false, fmt.Errorf("%w: the domain's runtimeConfig at height %d is refused: %v", errConfigRefused, h, err)
	}
	return cfg, v, true, nil
}
