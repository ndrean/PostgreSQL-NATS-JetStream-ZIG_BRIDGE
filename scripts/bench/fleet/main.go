// The trucks of scripts/bench/fleet/fleet.py: N simulated devices in one process, driven by
// commands on stdin, one JSON line per answer. Each opens the consumers libzb opens (one on its
// tenant's stream, one on CDC_PUBLIC) and acknowledges as it does; none keeps a replica.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
	"math/rand/v2"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type truck struct {
	Name, Tenant, jwt string
	kp                nkeys.KeyPair
	nc                *nats.Conn
	seq               [2]atomic.Uint64
	inbox             string
	gen               atomic.Int64
	rows              atomic.Int64
	left              [2]atomic.Int64
	names             [2]string
	lost, back        atomic.Int64
}

var mode = os.Getenv("MODE")
var stampRe = regexp.MustCompile(`t=(\d{13})`)
var mu sync.Mutex

// Delays in 5 ms steps: the driver adds the histograms of several processes.
var lat = map[int]int{}
var errs = map[string]int{}
var msgs, rows atomic.Int64

// mint signs a device's JWT as the bridge does: the scoped client key, its tenant as a tag.
func mint(sk nkeys.KeyPair, account, name, tenant string) *truck {
	kp, _ := nkeys.CreateUser()
	pub, _ := kp.PublicKey()
	iss, _ := sk.PublicKey()
	now := time.Now().Unix()
	claims := func(jti string) []byte {
		return fmt.Appendf(nil, `{"jti":"%s","iat":%d,"exp":%d,"iss":"%s","name":"%s","sub":"%s","nats":{"pub":{},"sub":{},"issuer_account":"%s","tags":["tenant:%s"],"type":"user","version":2}}`,
			jti, now, now+86400, iss, name, pub, account, tenant)
	}
	h := sha256.Sum256(claims(""))
	b64 := base64.RawURLEncoding.EncodeToString
	head := b64([]byte(`{"typ":"JWT","alg":"ed25519-nkey"}`)) + "." + b64(claims(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(h[:])))
	sig, _ := sk.Sign([]byte(head))
	return &truck{Name: name, Tenant: tenant, jwt: head + "." + b64(sig), kp: kp}
}

func fail(k string)                 { mu.Lock(); errs[k]++; mu.Unlock() }
func (t *truck) streams() [2]string { return [2]string{"CDC_" + t.Tenant, "CDC_PUBLIC"} }
func (t *truck) pull(i int) {
	t.left[i].Store(100)
	t.nc.PublishRequest("$JS.hub.API.CONSUMER.MSG.NEXT."+t.streams()[i]+"."+t.names[i], fmt.Sprintf("%s.p%d.%d", t.inbox, i, t.gen.Load()), []byte(`{"batch":100,"expires":25000000000,"max_bytes":2097152}`))
}

// One consumer per stream, as libzb opens it: durable, explicit acks, this table only, reaped after 120 s idle.
func (t *truck) open() bool {
	g := t.gen.Add(1)
	ok := true
	for i, st := range t.streams() {
		ten := t.Tenant
		if i == 1 {
			ten = "_default"
		}
		f := "cdc." + ten + ".positions.>"
		n := fmt.Sprintf("zbz%sx%d", t.Name, g)
		cfg := map[string]any{"name": n, "durable_name": n, "ack_policy": "explicit", "max_ack_pending": 512, "filter_subject": f, "inactive_threshold": int64(120 * time.Second), "deliver_policy": "new", "replay_policy": "instant"}
		if mode != "file" {
			cfg["mem_storage"] = true
		}
		if mode == "memnoack" {
			cfg["ack_policy"] = "none"
			delete(cfg, "max_ack_pending")
		}
		if s := t.seq[i].Load(); s > 0 {
			cfg["deliver_policy"] = "by_start_sequence"
			cfg["opt_start_seq"] = s + 1
		}
		b, _ := json.Marshal(map[string]any{"stream_name": st, "config": cfg})
		m, err := t.nc.Request("$JS.hub.API.CONSUMER.CREATE."+st+"."+n+"."+f, b, 30*time.Second)
		if err != nil {
			fail(strings.Split(st, "_")[0] + "_" + map[bool]string{true: "PUBLIC", false: "tenant"}[i == 1] + " create: " + err.Error())
			ok = false
			continue
		}
		var r struct{ Error *struct{ Description string } }
		json.Unmarshal(m.Data, &r)
		if r.Error != nil {
			fail(map[bool]string{true: "CDC_PUBLIC", false: "CDC_tenant"}[i == 1] + " create: " + r.Error.Description)
			ok = false
			continue
		}
		t.names[i] = n
		t.pull(i)
	}
	return ok
}
func (t *truck) on(m *nats.Msg) {
	i := int(m.Sub.Subject[len(m.Sub.Subject)-3] - '0')
	parts := strings.Split(m.Subject, ".")
	if m.Reply == "" || !strings.HasPrefix(m.Reply, "$JS.ACK") {
		if parts[len(parts)-1] == strconv.FormatInt(t.gen.Load(), 10) && m.Header.Get("Status") != "100" {
			t.pull(i)
		}
		return
	}
	a := strings.Split(m.Reply, ".")
	var s string
	if len(a) >= 11 {
		s = a[7]
	} else {
		s = a[5]
	}
	q, _ := strconv.ParseUint(s, 10, 64)
	now := float64(time.Now().UnixMicro()) / 1000
	if q > t.seq[i].Load() {
		t.seq[i].Store(q)
		fs := stampRe.FindAllSubmatch(m.Data, -1)
		t.rows.Add(int64(len(fs)))
		rows.Add(int64(len(fs)))
		if len(fs) > 0 {
			mu.Lock()
			for _, f := range fs {
				ms, _ := strconv.ParseFloat(string(f[1]), 64)
				lat[int(now-ms)/5*5]++
			}
			mu.Unlock()
		}
	}
	msgs.Add(1)
	if mode != "memnoack" {
		m.Respond(nil)
	}
	if t.left[i].Add(-1) == 0 {
		t.pull(i)
	}
}
func q(a []float64, p float64) float64 {
	if len(a) == 0 {
		return 0
	}
	return a[min(len(a)-1, int(float64(len(a))*p))]
}
func main() {
	url := os.Args[1]
	var fleet struct {
		Seed, Account    string
		First, Last, Per int
	}
	json.Unmarshal([]byte(os.Getenv("FLEET")), &fleet)
	var ts []*truck
	sk, err := nkeys.FromSeed([]byte(fleet.Seed))
	if err != nil {
		panic("FLEET: no usable signing seed")
	}
	for i := fleet.First; i < fleet.Last; i++ {
		ts = append(ts, mint(sk, fleet.Account, fmt.Sprintf("t%06d", i), fmt.Sprintf("zone%04d", i/fleet.Per)))
	}
	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		c := strings.Fields(in.Text())
		res := map[string]any{}
		mu.Lock()
		if c[0] != "stats" {
			errs = map[string]int{}
		}
		mu.Unlock()
		switch c[0] {
		case "connect", "reopen":
			conc, _ := strconv.Atoi(c[1])
			sem := make(chan struct{}, conc)
			var wg sync.WaitGroup
			start := time.Now()
			d := make([]float64, len(ts))
			var good atomic.Int64
			for k, t := range ts {
				wg.Add(1)
				go func() {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					if c[0] == "reopen" && t.nc != nil {
						t.nc.Close()
						t.nc = nil
					}
					if t.nc == nil {
						t.inbox = "_INBOX." + t.Name
						for a := 0; a < 6 && t.nc == nil; a++ {
							nc, err := nats.Connect(url, nats.UserJWT(func() (string, error) { return t.jwt, nil }, func(n []byte) ([]byte, error) { return t.kp.Sign(n) }), nats.CustomInboxPrefix(t.inbox), nats.Timeout(20*time.Second), nats.MaxReconnects(-1), nats.ReconnectWait(500*time.Millisecond), nats.ReconnectJitter(2*time.Second, 2*time.Second),
								nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, e error) {
									fail("async: " + e.Error()[:min(90, len(e.Error()))])
								}),
								nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) { t.lost.Store(time.Now().UnixMilli()); t.back.Store(0) }),
								nats.ReconnectHandler(func(_ *nats.Conn) {
									go func() {
										// As both clients do: a random hold within 10 s, then retries 2–6 s apart.
										time.Sleep(rand.N(10 * time.Second))
										for !t.open() {
											time.Sleep(2*time.Second + rand.N(4*time.Second))
										}
										t.back.Store(time.Now().UnixMilli())
									}()
								}))
							if err != nil {
								fail("dial: " + err.Error())
								time.Sleep(time.Duration(250<<a) * time.Millisecond)
								continue
							}
							t.nc = nc
						}
						if t.nc == nil {
							return
						}
						for i := 0; i < 2; i++ {
							t.nc.Subscribe(fmt.Sprintf("%s.p%d.*", t.inbox, i), t.on)
						}
					}
					if t.open() {
						good.Add(1)
					}
					d[k] = time.Since(start).Seconds()
				}()
			}
			wg.Wait()
			sort.Float64s(d)
			res["ok"] = good.Load()
			res["p50_s"] = q(d, .5)
			res["last_s"] = q(d, 1)
		case "stats":
			mu.Lock()
			res["rows"] = rows.Swap(0)
			res["msgs"] = msgs.Swap(0)
			res["hist"] = lat
			res["now"] = time.Now().UnixMilli()
			lat = map[int]int{}
			mu.Unlock()
			per := map[string][2]int64{}
			for _, t := range ts {
				n := t.rows.Swap(0)
				p, o := per[t.Tenant]
				if !o {
					p = [2]int64{n, n}
				}
				p[0] = min(p[0], n)
				p[1] = max(p[1], n)
				per[t.Tenant] = p
			}
			res["per"] = per
		case "recovery":
			var d []float64
			miss := 0
			for _, t := range ts {
				if t.back.Load() == 0 {
					miss++
				} else {
					d = append(d, float64(t.back.Load()-t.lost.Load())/1000)
				}
			}
			sort.Float64s(d)
			res["back"] = len(d)
			res["missing"] = miss
			res["p50_s"] = q(d, .5)
			res["p95_s"] = q(d, .95)
			res["last_s"] = q(d, 1)
		}
		mu.Lock()
		res["errs"] = errs
		out.Encode(res)
		mu.Unlock()
	}
}
