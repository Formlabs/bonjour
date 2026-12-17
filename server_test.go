package bonjour

import (
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Formlabs/dns"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

var querier = &net.UDPAddr{IP: net.ParseIP("10.35.9.68"), Port: 5353}

type sentPacket struct {
	msg   dns.Msg
	to    *net.UDPAddr
	group *net.UDPAddr // for a multicast packet sent to one family, that family's group
	// the interface a multicast packet was limited to, 0 for none
	ifIndex int
}

func testEntry(t *testing.T) *ServiceEntry {
	t.Helper()
	entry, err := MakeServiceEntry("Formlabs Fuse 1+ (10W) X", "_formlabs_formule._tcp", "local", 35, "X.local.",
		[]net.IP{net.ParseIP("10.35.15.50"), net.ParseIP("fe80::1")}, []string{"txtv=1", "app=formule"})
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func testServer(t *testing.T) (*Server, *[]sentPacket) {
	t.Helper()
	sent := &[]sentPacket{}
	s := &Server{ttl: 300}
	s.send = func(buf []byte, addr *net.UDPAddr, ifIndex int) error {
		p := sentPacket{to: addr, ifIndex: ifIndex}
		// a multicast packet has no destination host, and the group it went to if it
		// went to one family only
		if addr != nil && addr.IP.IsMulticast() {
			p.to, p.group = nil, addr
		}
		if err := p.msg.Unpack(buf); err != nil {
			t.Fatal(err)
		}
		*sent = append(*sent, p)
		return nil
	}
	return s, sent
}

// receive packs query as a client would and runs it through the server's receive path
func receive(t *testing.T, s *Server, entry *ServiceEntry, query *dns.Msg, from *net.UDPAddr) {
	t.Helper()
	buf, err := query.Pack()
	if err != nil {
		t.Fatal(err)
	}
	req, err := s.parsePacket(buf, from)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.handleQuery(entry, req, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func question(name string, qtype uint16, unicast bool) dns.Question {
	class := uint16(dns.ClassINET)
	if unicast {
		class |= 1 << 15
	}
	return dns.Question{Name: name, Qtype: qtype, Qclass: class}
}

func countTypes(rrs []dns.RR) map[uint16]int {
	counts := map[uint16]int{}
	for _, rr := range rrs {
		counts[rr.Header().Rrtype]++
	}
	return counts
}

func TestNamesMatchIgnoringCaseAndEscaping(t *testing.T) {
	entry := testEntry(t)
	cases := []struct {
		name  string
		qtype uint16
		want  []uint16
	}{
		{entry.ServiceInstanceName(), dns.TypeSRV, []uint16{dns.TypeSRV, dns.TypeTXT}},
		{strings.ToLower(entry.ServiceInstanceName()), dns.TypeSRV, []uint16{dns.TypeSRV, dns.TypeTXT}},
		{strings.ToUpper(entry.ServiceInstanceName()), dns.TypeTXT, []uint16{dns.TypeSRV, dns.TypeTXT}},
		{strings.ToUpper(entry.HostName), dns.TypeA, []uint16{dns.TypeA, dns.TypeAAAA}},
		{strings.ToUpper(entry.ServiceName()), dns.TypePTR, []uint16{dns.TypePTR}},
	}
	for _, c := range cases {
		s, sent := testServer(t)
		q := new(dns.Msg)
		q.Question = []dns.Question{question(c.name, c.qtype, true)}
		receive(t, s, entry, q, querier)
		if len(*sent) != 1 {
			t.Fatalf("%q: got %d replies, want 1", c.name, len(*sent))
		}
		types := countTypes((*sent)[0].msg.Answer)
		for _, want := range c.want {
			if types[want] == 0 {
				t.Errorf("%q: reply has no %s record", c.name, dns.TypeToString[want])
			}
		}
	}
}

func TestCanonicalName(t *testing.T) {
	cases := map[string]string{
		`Formlabs\ Fuse\ 1+\ \(10W\)\ X._formlabs_formule._tcp.local.`: "formlabs fuse 1+ (10w) x._formlabs_formule._tcp.local.",
		`A\.B\\C\032D.local.`: `a\.b\\c d.local.`,
		`X.LOCAL.`:            "x.local.",
		// a dot inside a label is not a label separator
		`a\.b.local.`:   `a\.b.local.`,
		`a\046b.local.`: `a\.b.local.`,
		// only A to Z fold: \195\137 is the UTF-8 for É, \195\169 for é
		`\195\137.local.`: "\xc3\x89.local.",
		`\195\169.local.`: "\xc3\xa9.local.",
		`\065.local.`:     "a.local.",
	}
	for in, want := range cases {
		if got := canonicalName(in); got != want {
			t.Errorf("canonicalName(%q) = %q, want %q", in, got, want)
		}
	}
}

func browseWithKnownAnswer(entry *ServiceEntry, instance string, ttl uint32) *dns.Msg {
	q := new(dns.Msg)
	q.Question = []dns.Question{question(entry.ServiceName(), dns.TypePTR, true)}
	q.Answer = []dns.RR{&dns.PTR{
		Hdr: dns.RR_Header{Name: entry.ServiceName(), Rrtype: dns.TypePTR, Class: dns.ClassINET, Ttl: ttl},
		Ptr: instance + "." + entry.ServiceName(),
	}}
	return q
}

func TestKnownAnswerSuppression(t *testing.T) {
	entry := testEntry(t)
	cases := []struct {
		desc      string
		instance  string
		ttl       uint32
		wantReply bool
	}{
		{"unrelated known answer", "Formlabs Form 4 Y", 300, true},
		{"own PTR at full TTL", entry.Instance, 300, false},
		{"own PTR at half TTL", strings.ToUpper(entry.Instance), 150, false},
		{"own PTR below half TTL", entry.Instance, 100, true},
	}
	for _, c := range cases {
		s, sent := testServer(t)
		receive(t, s, entry, browseWithKnownAnswer(entry, c.instance, c.ttl), querier)
		if got := len(*sent) == 1 && countTypes((*sent)[0].msg.Answer)[dns.TypePTR] == 1; got != c.wantReply {
			t.Errorf("%s: PTR reply sent = %v, want %v", c.desc, got, c.wantReply)
		}
	}
}

// RFC 6762 11: a query sent to the multicast group is on the link whatever its source
// address, so hosts on another subnet of the same link are answered too
func TestSourcesOnOtherSubnetsAreAnswered(t *testing.T) {
	entry := testEntry(t)
	for _, from := range []string{"10.35.9.68", "192.168.1.20", "169.254.10.1", "fe80::2", "2001:db8::2"} {
		s, sent := testServer(t)
		q := new(dns.Msg)
		q.Question = []dns.Question{question(entry.HostName, dns.TypeA, false)}
		receive(t, s, entry, q, &net.UDPAddr{IP: net.ParseIP(from), Port: 5353})
		if len(*sent) != 1 {
			t.Errorf("query from %s: got %d replies, want 1", from, len(*sent))
		}
	}
}

func TestOnlyPlainQueriesAreAnswered(t *testing.T) {
	entry := testEntry(t)
	cases := []struct {
		desc string
		set  func(m *dns.Msg)
	}{
		{"response", func(m *dns.Msg) { m.Response = true }},
		{"non-zero opcode", func(m *dns.Msg) { m.Opcode = dns.OpcodeUpdate }},
		{"non-zero response code", func(m *dns.Msg) { m.Rcode = dns.RcodeServerFailure }},
	}
	for _, c := range cases {
		s, sent := testServer(t)
		m := browseWithKnownAnswer(entry, "Formlabs Form 4 Y", 300)
		c.set(m)
		receive(t, s, entry, m, querier)
		if len(*sent) != 0 {
			t.Errorf("%s: got %d replies, want 0", c.desc, len(*sent))
		}
	}
}

// A record set sent with the cache-flush bit replaces the set its receivers hold, so
// when the querier knows only some of the host's addresses the whole set is sent
func TestUniqueRecordSetsAreSentWhole(t *testing.T) {
	entry, err := MakeServiceEntry("X", "_formlabs_formule._tcp", "local", 35, "X.local.",
		[]net.IP{net.ParseIP("fe80::1"), net.ParseIP("2001:db8::1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	known := func(ips ...string) []dns.RR {
		var rrs []dns.RR
		for _, ip := range ips {
			rrs = append(rrs, &dns.AAAA{
				Hdr:  dns.RR_Header{Name: entry.HostName, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: 300},
				AAAA: net.ParseIP(ip),
			})
		}
		return rrs
	}
	cases := []struct {
		desc  string
		known []dns.RR
		want  int
	}{
		{"none known", nil, 2},
		{"one of two known", known("fe80::1"), 2},
		{"both known", known("fe80::1", "2001:db8::1"), 0},
	}
	for _, c := range cases {
		s, sent := testServer(t)
		q := new(dns.Msg)
		q.Question = []dns.Question{question(entry.HostName, dns.TypeAAAA, false)}
		q.Answer = c.known
		receive(t, s, entry, q, querier)
		got := 0
		if len(*sent) == 1 {
			got = countTypes((*sent)[0].msg.Answer)[dns.TypeAAAA]
		}
		if got != c.want {
			t.Errorf("%s: reply holds %d AAAA records, want %d", c.desc, got, c.want)
		}
	}
}

func TestCacheFlushOnUniqueRecordsOnly(t *testing.T) {
	entry := testEntry(t)
	for _, name := range []string{entry.HostName, entry.ServiceName(), entry.ServiceInstanceName(), entry.ServiceTypeName()} {
		for _, unicast := range []bool{true, false} {
			s, sent := testServer(t)
			q := new(dns.Msg)
			q.Question = []dns.Question{question(name, dns.TypeANY, unicast)}
			receive(t, s, entry, q, querier)
			if len(*sent) != 1 {
				t.Fatalf("%s unicast=%v: got %d replies, want 1", name, unicast, len(*sent))
			}
			reply := &(*sent)[0].msg
			for _, rr := range append(reply.Answer, reply.Extra...) {
				shared := rr.Header().Rrtype == dns.TypePTR
				if flush := rr.Header().Class&cacheFlushBit != 0; flush == shared {
					t.Errorf("%s unicast=%v: %s has cache-flush %v", name, unicast, dns.TypeToString[rr.Header().Rrtype], flush)
				}
			}
		}
	}
}

// RFC 6762 18: a response has QR and AA set, a zero ID and no question section
func TestResponseHeader(t *testing.T) {
	entry := testEntry(t)
	for _, unicast := range []bool{true, false} {
		s, sent := testServer(t)
		q := new(dns.Msg)
		q.Id = 1234
		q.Question = []dns.Question{question(entry.HostName, dns.TypeA, unicast)}
		receive(t, s, entry, q, querier)
		if len(*sent) != 1 {
			t.Fatalf("unicast %v: got %d replies, want 1", unicast, len(*sent))
		}
		p := (*sent)[0]
		if !p.msg.Response || !p.msg.Authoritative || p.msg.Opcode != dns.OpcodeQuery {
			t.Errorf("unicast %v: header %+v, want QR and AA set and opcode 0", unicast, p.msg.MsgHdr)
		}
		if (p.to != nil) != unicast {
			t.Errorf("unicast %v: sent to %v", unicast, p.to)
		}
		if p.msg.Id != 0 || len(p.msg.Question) != 0 {
			t.Errorf("unicast %v: id %d and %d questions, want 0 and 0", unicast, p.msg.Id, len(p.msg.Question))
		}
	}
}

// accept packs query as a client would and runs it through the path packets take from
// the sockets, where truncated queries are held
func accept(t *testing.T, s *Server, entry *ServiceEntry, query *dns.Msg, from *net.UDPAddr, now time.Time) {
	t.Helper()
	acceptOn(t, s, entry, query, from, 0, now)
}

// acceptOn is accept for a query that arrived on the interface ifIndex
func acceptOn(t *testing.T, s *Server, entry *ServiceEntry, query *dns.Msg, from *net.UDPAddr, ifIndex int, now time.Time) {
	t.Helper()
	buf, err := query.Pack()
	if err != nil {
		t.Fatal(err)
	}
	req, err := s.parsePacket(buf, from)
	if err != nil {
		t.Fatal(err)
	}
	req.ifIndex = ifIndex
	s.accept(entry, req, now)
}

// A querier that knows more printers than fit in one packet sets the TC bit and lists
// the rest in further packets, which hold no question. Its query is held until those
// have had time to arrive, and answered with all its known answers applied.
func TestTruncatedQueriesWaitForTheirKnownAnswers(t *testing.T) {
	entry := testEntry(t)
	other := &net.UDPAddr{IP: net.ParseIP("10.35.9.69"), Port: 5353}
	known := func(instance string, truncated bool) *dns.Msg {
		m := browseWithKnownAnswer(entry, instance, 300)
		m.Question = nil
		m.Truncated = truncated
		return m
	}
	for _, c := range []struct {
		desc          string
		first         string // instance listed in the query itself
		continuations []*dns.Msg
		contFrom      *net.UDPAddr
		want          int
	}{
		{"no continuation arrives", "Formlabs Form 4 Other", nil, querier, 1},
		{"continuation does not list us", "Formlabs Form 4 Other", []*dns.Msg{known("Formlabs Form 4 Another", false)}, querier, 1},
		{"continuation lists us", "Formlabs Form 4 Other", []*dns.Msg{known(entry.Instance, false)}, querier, 0},
		{"second continuation lists us", "Formlabs Form 4 Other", []*dns.Msg{known("Formlabs Form 4 Another", true), known(entry.Instance, false)}, querier, 0},
		{"query itself lists us", entry.Instance, nil, querier, 0},
		{"another host lists us", "Formlabs Form 4 Other", []*dns.Msg{known(entry.Instance, false)}, other, 1},
	} {
		s, sent := testServer(t)
		now := time.Now()
		q := browseWithKnownAnswer(entry, c.first, 300)
		q.Truncated = true
		accept(t, s, entry, q, querier, now)
		for i, cont := range c.continuations {
			accept(t, s, entry, cont, c.contFrom, now.Add(time.Duration(i+1)*10*time.Millisecond))
		}
		if len(*sent) != 0 || len(s.held) != 1 || s.heldTimer == nil {
			t.Fatalf("%s: %d replies sent and %d queries held before the wait is over, want 0 and 1", c.desc, len(*sent), len(s.held))
		}
		s.answerHeld(entry, now.Add(truncatedWait-time.Millisecond))
		if len(*sent) != 0 {
			t.Fatalf("%s: answered before the wait was over", c.desc)
		}
		s.answerHeld(entry, now.Add(truncatedWait+20*time.Millisecond))
		if len(*sent) != c.want || len(s.held) != 0 || s.heldTimer != nil {
			t.Errorf("%s: %d replies sent and %d queries still held, want %d and 0", c.desc, len(*sent), len(s.held), c.want)
		}
	}
}

// Queries that are not truncated are answered at once, also while another querier's
// truncated query waits, and a querier cannot make its own wait last forever
func TestTruncatedQueryWaitIsBounded(t *testing.T) {
	entry := testEntry(t)
	other := &net.UDPAddr{IP: net.ParseIP("10.35.9.69"), Port: 5353}
	s, sent := testServer(t)
	now := time.Now()
	tc := browseWithKnownAnswer(entry, "Formlabs Form 4 Other", 300)
	tc.Truncated = true
	accept(t, s, entry, tc, querier, now)

	plain := new(dns.Msg)
	plain.Question = []dns.Question{question(entry.ServiceName(), dns.TypePTR, false)}
	accept(t, s, entry, plain, other, now)
	if len(*sent) != 1 || len(s.held) != 1 {
		t.Fatalf("%d replies sent and %d queries held after another host's plain query, want 1 and 1", len(*sent), len(s.held))
	}

	// truncated continuations keep arriving; the answer goes out by the limit all the same
	more := browseWithKnownAnswer(entry, "Formlabs Form 4 Another", 300)
	more.Question = nil
	more.Truncated = true
	for at := now; at.Before(now.Add(3 * time.Second)); at = at.Add(100 * time.Millisecond) {
		accept(t, s, entry, more, querier, at)
		s.answerHeld(entry, at)
	}
	if len(*sent) != 2 || len(s.held) != 0 {
		t.Errorf("%d replies sent and %d queries held after 3 s of truncated continuations, want 2 and 0", len(*sent), len(s.held))
	}

	// a new query from a querier whose query is held ends the wait for the held one
	*sent = nil
	accept(t, s, entry, tc, querier, now)
	accept(t, s, entry, plain, querier, now.Add(50*time.Millisecond))
	if len(*sent) != 2 || len(s.held) != 0 {
		t.Errorf("%d replies sent and %d queries held after a second query from the same host, want 2 and 0", len(*sent), len(s.held))
	}

	// with too many queriers waiting, further truncated queries are answered at once
	*sent = nil
	for i := 0; i < maxHeldQueries+5; i++ {
		accept(t, s, entry, tc, &net.UDPAddr{IP: net.IPv4(10, 35, 10, byte(i)), Port: 5353}, now)
	}
	if len(s.held) != maxHeldQueries || len(*sent) != 5 {
		t.Errorf("%d queries held and %d answered at once, want %d and 5", len(s.held), len(*sent), maxHeldQueries)
	}
}

// The records are announced four times when the server starts and four times more
// when they change, and not again after that
func TestAnnouncementsStop(t *testing.T) {
	entry := testEntry(t)
	const interval = 20 * time.Millisecond
	var mu sync.Mutex
	var sent []dns.Msg
	var times []time.Time
	s := &Server{ttl: 300, announceInterval: interval, initialEntry: entry, shutdownChan: make(chan bool)}
	s.send = func(buf []byte, addr *net.UDPAddr, ifIndex int) error {
		var m dns.Msg
		if err := m.Unpack(buf); err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		sent = append(sent, m)
		times = append(times, time.Now())
		return nil
	}
	addresses := func(from, to int) (ips []string) {
		mu.Lock()
		defer mu.Unlock()
		if len(sent) < to {
			t.Fatalf("%d announcements sent, want at least %d", len(sent), to)
		}
		for _, m := range sent[from:to] {
			for _, rr := range m.Extra {
				if a, ok := rr.(*dns.A); ok {
					ips = append(ips, a.A.String())
				}
			}
		}
		return ips
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(sent)
	}

	entries := make(chan *ServiceEntry)
	s.waitGroup.Add(1)
	start := time.Now()
	go s.mainloop(entries)
	defer func() { s.shutdownChan <- true }()

	// the burst ends 8 intervals after the start; nothing follows in the next 17
	time.Sleep(25 * interval)
	if n := count(); n != announceCount {
		t.Fatalf("%d announcements after the first burst, want %d", n, announceCount)
	}
	if ips := addresses(0, 4); !slices.Equal(ips, []string{"10.35.15.50", "10.35.15.50", "10.35.15.50", "10.35.15.50"}) {
		t.Errorf("first burst announced addresses %v", ips)
	}
	mu.Lock()
	for i, want := range []time.Duration{1, 2, 4, 8} {
		if got := times[i].Sub(start); got < want*interval {
			t.Errorf("announcement %d sent after %v, want at least %v", i, got, want*interval)
		}
	}
	mu.Unlock()

	changed := testEntry(t)
	changed.AddrsIPv4 = []net.IP{net.ParseIP("10.35.15.51").To4()}
	entries <- changed
	time.Sleep(25 * interval)
	if n := count(); n != 2*announceCount {
		t.Fatalf("%d announcements after the records changed, want %d", n, 2*announceCount)
	}
	if ips := addresses(4, 8); !slices.Equal(ips, []string{"10.35.15.51", "10.35.15.51", "10.35.15.51", "10.35.15.51"}) {
		t.Errorf("second burst announced addresses %v", ips)
	}

	// a change in the middle of a burst starts the burst over with the new records
	entries <- entry
	time.Sleep(3 * interval)
	during := count()
	entries <- changed
	time.Sleep(25 * interval)
	if n := count(); n != during+announceCount {
		t.Errorf("%d announcements after a change in mid-burst, want %d", n-during, announceCount)
	}
}

// Once the announcements are done the records are repeated at the keep-alive interval,
// and a change of the records starts over with the announcements
func TestKeepAliveAnnouncements(t *testing.T) {
	entry := testEntry(t)
	const interval = 20 * time.Millisecond
	const keepAlive = 10 * interval
	var mu sync.Mutex
	var times []time.Time
	s := &Server{ttl: 300, announceInterval: interval, keepAliveInterval: keepAlive, initialEntry: entry, shutdownChan: make(chan bool)}
	s.send = func(buf []byte, addr *net.UDPAddr, ifIndex int) error {
		mu.Lock()
		defer mu.Unlock()
		times = append(times, time.Now())
		return nil
	}
	sent := func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(times)
	}
	entries := make(chan *ServiceEntry)
	s.waitGroup.Add(1)
	go s.mainloop(entries)
	defer func() { s.shutdownChan <- true }()

	// the announcements end 8 intervals after the start; keep-alives follow 10 intervals apart
	time.Sleep(8*interval + 2*keepAlive + keepAlive/2)
	got := sent()
	if n := len(got) - announceCount; n < 2 || n > 3 {
		t.Fatalf("%d keep-alive announcements in two and a half keep-alive intervals, want 2", n)
	}
	for i := announceCount; i < len(got); i++ {
		if gap := got[i].Sub(got[i-1]); gap < keepAlive {
			t.Errorf("keep-alive %d came %v after the announcement before it, want at least %v", i-announceCount, gap, keepAlive)
		}
	}

	// a change announces afresh: four announcements within 8 intervals, less than one keep-alive
	before := len(sent())
	entries <- entry
	time.Sleep(9 * interval)
	if n := len(sent()) - before; n != announceCount {
		t.Errorf("%d announcements in the 9 intervals after a change, want %d", n, announceCount)
	}
}

// Multicast packets go out on an interface only for the address families it has an
// address of
func TestAddressFamilies(t *testing.T) {
	ipnet := func(s string) net.Addr {
		ip, n, err := net.ParseCIDR(s)
		if err != nil {
			t.Fatal(err)
		}
		n.IP = ip
		return n
	}
	for _, c := range []struct {
		desc       string
		addrs      []net.Addr
		has4, has6 bool
	}{
		{"no addresses, as on Wi-Fi that has not joined a network", nil, false, false},
		{"IPv4 only", []net.Addr{ipnet("10.35.6.90/21")}, true, false},
		{"link-local IPv6 only", []net.Addr{ipnet("fe80::2ecf:67ff:fee3:91a0/64")}, false, true},
		{"both", []net.Addr{ipnet("10.35.6.90/21"), ipnet("fe80::2ecf:67ff:fee3:91a0/64")}, true, true},
		{"an address without a mask", []net.Addr{&net.IPAddr{IP: net.ParseIP("192.168.1.5")}}, true, false},
		{"an address of another kind", []net.Addr{&net.UnixAddr{Name: "x"}}, false, false},
	} {
		if has4, has6 := addressFamilies(c.addrs); has4 != c.has4 || has6 != c.has6 {
			t.Errorf("%s: got IPv4 %v and IPv6 %v, want %v and %v", c.desc, has4, has6, c.has4, c.has6)
		}
	}
}

// A multicast reply goes to the group of the family the query came in on. A querier
// with both families asks on both, and would otherwise get every reply twice on each.
func TestMulticastRepliesStayOnTheQuerysFamily(t *testing.T) {
	entry := testEntry(t)
	q := new(dns.Msg)
	q.Question = []dns.Question{question(entry.ServiceName(), dns.TypePTR, false)}
	for _, c := range []struct {
		from *net.UDPAddr
		want *net.UDPAddr
	}{
		{querier, ipv4Addr},
		{&net.UDPAddr{IP: net.ParseIP("fe80::70b0:4970:ef1a:ad2a"), Port: 5353, Zone: "eth0"}, ipv6Addr},
	} {
		s, sent := testServer(t)
		receive(t, s, entry, q, c.from)
		if len(*sent) != 1 || (*sent)[0].to != nil || (*sent)[0].group != c.want {
			t.Fatalf("query from %v: %d replies, to %v, group %v; want 1 reply to group %v", c.from, len(*sent), (*sent)[0].to, (*sent)[0].group, c.want)
		}
	}

	// a truncated query that was held is answered on its family too
	s, sent := testServer(t)
	tc := browseWithKnownAnswer(entry, "Formlabs Form 4 Other", 300)
	tc.Question = q.Question
	tc.Truncated = true
	now := time.Now()
	accept(t, s, entry, tc, &net.UDPAddr{IP: net.ParseIP("fe80::1"), Port: 5353}, now)
	s.answerHeld(entry, now.Add(time.Second))
	if len(*sent) != 1 || (*sent)[0].group != ipv6Addr {
		t.Errorf("held query from an IPv6 host: %d replies, want 1 to the IPv6 group", len(*sent))
	}

	// announcements still go to both families
	s, sent = testServer(t)
	announcement := new(dns.Msg)
	s.composeLookupAnswers(entry, announcement, s.ttl)
	if err := s.multicastResponse(announcement); err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 || (*sent)[0].to != nil || (*sent)[0].group != nil {
		t.Errorf("announcement went to group %v, want both", (*sent)[0].group)
	}
}

func TestMulticastRepliesStayOnTheQuerysInterface(t *testing.T) {
	entry := testEntry(t)
	plain := new(dns.Msg)
	plain.Question = []dns.Question{question(entry.ServiceName(), dns.TypePTR, false)}
	tc := browseWithKnownAnswer(entry, "Formlabs Form 4 Other", 300)
	tc.Question = plain.Question
	tc.Truncated = true
	now := time.Now()

	for _, ifIndex := range []int{0, 2, 3} {
		s, sent := testServer(t)
		acceptOn(t, s, entry, plain, querier, ifIndex, now)
		if len(*sent) != 1 || (*sent)[0].ifIndex != ifIndex {
			t.Errorf("query on interface %d: sent %+v, want 1 reply on that interface", ifIndex, *sent)
		}
	}

	// the same querier on two interfaces: neither copy of its truncated query ends the
	// wait for the other, and known answers count on the interface they arrived on
	s, sent := testServer(t)
	acceptOn(t, s, entry, tc, querier, 2, now)
	acceptOn(t, s, entry, tc, querier, 3, now)
	if len(*sent) != 0 || len(s.held) != 2 {
		t.Fatalf("%d replies sent and %d queries held, want 0 and 2", len(*sent), len(s.held))
	}
	rest := browseWithKnownAnswer(entry, entry.Instance, 300)
	rest.Question = nil
	acceptOn(t, s, entry, rest, querier, 2, now)
	s.answerHeld(entry, now.Add(time.Second))
	if len(*sent) != 1 || (*sent)[0].ifIndex != 3 {
		t.Errorf("sent %+v, want 1 reply on interface 3", *sent)
	}

	// announcements still go out on every interface
	s, sent = testServer(t)
	announcement := new(dns.Msg)
	s.composeLookupAnswers(entry, announcement, s.ttl)
	if err := s.multicastResponse(announcement); err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 || (*sent)[0].ifIndex != 0 {
		t.Errorf("sent %+v, want 1 announcement on every interface", *sent)
	}
}

// The interface a packet arrived on is read from the socket
func TestArrivalInterface(t *testing.T) {
	for _, c := range []struct{ network, ip string }{{"udp4", "127.0.0.1"}, {"udp6", "::1"}} {
		t.Run(c.network, func(t *testing.T) {
			conn, err := net.ListenUDP(c.network, &net.UDPAddr{IP: net.ParseIP(c.ip)})
			if err != nil {
				t.Skip(err)
			}
			defer conn.Close()
			if c.network == "udp4" {
				err = ipv4.NewPacketConn(conn).SetControlMessage(ipv4.FlagInterface, true)
			} else {
				err = ipv6.NewPacketConn(conn).SetControlMessage(ipv6.FlagInterface, true)
			}
			if err != nil {
				t.Fatal(err)
			}
			client, err := net.DialUDP(c.network, nil, conn.LocalAddr().(*net.UDPAddr))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			q := new(dns.Msg)
			q.Question = []dns.Question{question("_formlabs_formule._tcp.local.", dns.TypePTR, false)}
			buf, err := q.Pack()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Write(buf); err != nil {
				t.Fatal(err)
			}

			s := &Server{}
			requests := make(chan *Request, 1)
			s.waitGroup.Add(1)
			go s.recv(conn, requests)
			defer func() {
				s.shouldShutdown.Store(true)
				s.waitGroup.Wait()
			}()
			select {
			case r := <-requests:
				ifi, err := net.InterfaceByIndex(r.ifIndex)
				if err != nil || ifi.Flags&net.FlagLoopback == 0 {
					t.Errorf("arrived on interface %d (%v, %v), want the loopback interface", r.ifIndex, ifi, err)
				}
			case <-time.After(2 * time.Second):
				t.Error("no packet received")
			}
		})
	}
}

// A record is multicast at most once a second on an interface and address family
func TestMulticastRepliesAreRateLimited(t *testing.T) {
	entry := testEntry(t)
	ask := func(name string, unicast bool, known ...dns.RR) *dns.Msg {
		m := new(dns.Msg)
		m.Question = []dns.Question{question(name, dns.TypeANY, unicast)}
		m.Answer = known
		return m
	}
	browse, host := ask(entry.ServiceName(), false), ask(entry.HostName, false)
	addresses := new(dns.Msg)
	(&Server{}).composeHostAnswers(entry, addresses, 300)
	// testEntry has one address of each type
	hostKnowingA := ask(entry.HostName, false, addresses.Answer[0])
	other := &net.UDPAddr{IP: net.ParseIP("10.35.9.69"), Port: 5353}
	ipv6Querier := &net.UDPAddr{IP: net.ParseIP("fe80::2"), Port: 5353, Zone: "eth0"}
	now := time.Now()
	types := func(rrs []dns.RR) string {
		var names []string
		for _, rr := range rrs {
			names = append(names, dns.TypeToString[rr.Header().Rrtype])
		}
		return strings.Join(names, " ")
	}

	for _, c := range []struct {
		desc          string
		first, second *dns.Msg
		from          *net.UDPAddr
		ifIndex       int
		after         time.Duration
		answer, extra string // the record types in the second reply; no answer for no reply
	}{
		{"same query within a second", browse, browse, querier, 2, 900 * time.Millisecond, "", ""},
		{"another querier within a second", browse, browse, other, 2, 900 * time.Millisecond, "", ""},
		{"name in another case", browse, ask(strings.ToUpper(entry.ServiceName()), false), querier, 2, 0, "", ""},
		{"after a second", browse, browse, querier, 2, time.Second, "PTR", "SRV TXT A AAAA"},
		{"another interface", browse, browse, querier, 3, 0, "PTR", "SRV TXT A AAAA"},
		{"another address family", browse, browse, ipv6Querier, 2, 0, "PTR", "SRV TXT A AAAA"},
		{"unicast reply", browse, ask(entry.ServiceName(), true), querier, 2, 0, "PTR", "SRV TXT A AAAA"},
		{"addresses sent as additional records", browse, host, querier, 2, 0, "", ""},
		{"addresses sent as answers", host, browse, querier, 2, 0, "PTR", "SRV TXT"},
		{"a record the first querier knew", hostKnowingA, host, querier, 2, 0, "A", ""},
	} {
		s, sent := testServer(t)
		s.recordInterval = time.Second
		acceptOn(t, s, entry, c.first, querier, 2, now)
		if len(*sent) != 1 {
			t.Fatalf("%s: %d replies to the first query, want 1", c.desc, len(*sent))
		}
		*sent = nil
		acceptOn(t, s, entry, c.second, c.from, c.ifIndex, now.Add(c.after))
		if c.answer == "" {
			if len(*sent) != 0 {
				t.Errorf("%s: %d replies, want 0", c.desc, len(*sent))
			}
			continue
		}
		if len(*sent) != 1 {
			t.Errorf("%s: %d replies, want 1", c.desc, len(*sent))
			continue
		}
		if answer, extra := types((*sent)[0].msg.Answer), types((*sent)[0].msg.Extra); answer != c.answer || extra != c.extra {
			t.Errorf("%s: replied with %q and additional %q, want %q and %q", c.desc, answer, extra, c.answer, c.extra)
		}
	}

	// queries that get no reply do not put off the next one: steady queries are
	// answered every second
	s, sent := testServer(t)
	s.recordInterval = time.Second
	for at := time.Duration(0); at < 3*time.Second; at += 100 * time.Millisecond {
		acceptOn(t, s, entry, browse, querier, 2, now.Add(at))
	}
	if len(*sent) != 3 {
		t.Errorf("%d replies to queries every 100 ms for 3 s, want 3", len(*sent))
	}

	// a reply that could not be sent does not count
	s, sent = testServer(t)
	s.recordInterval = time.Second
	send := s.send
	s.send = func([]byte, *net.UDPAddr, int) error { return errors.New("interface is down") }
	acceptOn(t, s, entry, browse, querier, 2, now)
	s.send = send
	acceptOn(t, s, entry, browse, querier, 2, now)
	if len(*sent) != 1 {
		t.Errorf("%d replies after one that failed, want 1", len(*sent))
	}

	// an added address is sent at once, together with the one just sent
	s, sent = testServer(t)
	s.recordInterval = time.Second
	acceptOn(t, s, entry, host, querier, 2, now)
	changed := testEntry(t)
	changed.AddrsIPv4 = append(changed.AddrsIPv4, net.IPv4(10, 35, 15, 51))
	acceptOn(t, s, changed, host, querier, 2, now)
	if len(*sent) != 2 || types((*sent)[1].msg.Answer) != "A A" {
		t.Errorf("%d replies after an address was added, want 2, the second with both IPv4 addresses", len(*sent))
	}
}

// Announcements and replies do not repeat each other's records within a second, and
// traffic on one link does not hold up the announcement on another
func TestAnnouncementsAreRateLimited(t *testing.T) {
	entry := testEntry(t)
	browse, host := new(dns.Msg), new(dns.Msg)
	browse.Question = []dns.Question{question(entry.ServiceName(), dns.TypePTR, false)}
	host.Question = []dns.Question{question(entry.HostName, dns.TypeA, false)}
	links := []link{{ipv4Addr, 2}, {ipv6Addr, 2}, {ipv4Addr, 3}}
	now := time.Now()
	announce := func(t *testing.T, s *Server, at time.Time) {
		t.Helper()
		if err := s.announce(entry, links, at); err != nil {
			t.Fatal(err)
		}
	}
	// the records of a whole announcement: two PTRs, SRV and TXT, and the addresses
	const answers, extras = 4, 2

	for _, c := range []struct {
		desc            string
		query           *dns.Msg
		after           time.Duration
		answers, extras int // on the link of the query
	}{
		{"after a browse reply", browse, 900 * time.Millisecond, 1, 0},
		{"after a host reply", host, 900 * time.Millisecond, answers, 0},
		{"a second after a browse reply", browse, time.Second, answers, extras},
	} {
		s, sent := testServer(t)
		s.recordInterval = time.Second
		acceptOn(t, s, entry, c.query, querier, 2, now)
		*sent = nil
		announce(t, s, now.Add(c.after))
		if len(*sent) != len(links) {
			t.Errorf("%s: announced on %d links, want %d", c.desc, len(*sent), len(links))
			continue
		}
		for i, p := range *sent {
			wantAnswers, wantExtras := answers, extras
			if i == 0 {
				wantAnswers, wantExtras = c.answers, c.extras
			}
			if p.group != links[i].group || p.ifIndex != links[i].ifIndex || len(p.msg.Answer) != wantAnswers || len(p.msg.Extra) != wantExtras {
				t.Errorf("%s: announced %d answers and %d additional records to %v on interface %d, want %d and %d to %v on %d", c.desc,
					len(p.msg.Answer), len(p.msg.Extra), p.group, p.ifIndex, wantAnswers, wantExtras, links[i].group, links[i].ifIndex)
			}
		}
	}

	// a new address is announced also when the rest of the records was just sent
	s, sent := testServer(t)
	s.recordInterval = time.Second
	announce(t, s, now)
	*sent = nil
	changed := testEntry(t)
	changed.AddrsIPv4 = append(changed.AddrsIPv4, net.IPv4(10, 35, 15, 51))
	if err := s.announce(changed, links[:1], now); err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 || countTypes((*sent)[0].msg.Answer)[dns.TypeA] != 2 {
		t.Errorf("sent %+v, want 1 announcement with both IPv4 addresses", *sent)
	}

	// replies within a second after an announcement are left out on its links only
	s, sent = testServer(t)
	s.recordInterval = time.Second
	announce(t, s, now)
	*sent = nil
	acceptOn(t, s, entry, browse, querier, 2, now.Add(900*time.Millisecond))
	acceptOn(t, s, entry, browse, querier, 3, now.Add(900*time.Millisecond))
	if len(*sent) != 0 {
		t.Errorf("%d replies within a second after an announcement, want 0", len(*sent))
	}
	acceptOn(t, s, entry, browse, querier, 4, now.Add(900*time.Millisecond))
	acceptOn(t, s, entry, browse, querier, 2, now.Add(time.Second))
	if len(*sent) != 2 {
		t.Errorf("%d replies on another link and after a second, want 2", len(*sent))
	}

	// a link on which the announcement failed does not count as sent to
	s, sent = testServer(t)
	s.recordInterval = time.Second
	send := s.send
	s.send = func(buf []byte, addr *net.UDPAddr, ifIndex int) error {
		if ifIndex == 3 {
			return errors.New("interface is down")
		}
		return send(buf, addr, ifIndex)
	}
	if err := s.announce(entry, links, now); err == nil {
		t.Error("no error from an announcement that failed on a link")
	}
	s.send = send
	*sent = nil
	acceptOn(t, s, entry, browse, querier, 2, now)
	acceptOn(t, s, entry, browse, querier, 3, now)
	if len(*sent) != 1 || (*sent)[0].ifIndex != 3 {
		t.Errorf("sent %+v, want 1 reply, on the link that missed the announcement", *sent)
	}
}

// Queries that keep some records recent on every link hold up neither the announcements
// nor the other records in them
func TestAnnouncementsAreNotStarved(t *testing.T) {
	entry := testEntry(t)
	host := new(dns.Msg)
	host.Question = []dns.Question{question(entry.HostName, dns.TypeA, false)}
	const interval = 20 * time.Millisecond
	s, _ := testServer(t)
	s.announceInterval, s.recordInterval = interval, time.Hour
	s.initialEntry, s.shutdownChan = entry, make(chan bool)
	// with an interval of an hour, these stay recent for the whole test
	acceptOn(t, s, entry, host, querier, 0, time.Now())
	announced := make(chan int, 10)
	s.send = func(buf []byte, addr *net.UDPAddr, ifIndex int) error {
		var m dns.Msg
		if err := m.Unpack(buf); err != nil {
			t.Error(err)
		}
		announced <- len(m.Answer)
		return nil
	}
	s.waitGroup.Add(1)
	go s.mainloop(make(chan *ServiceEntry))
	select {
	case n := <-announced:
		if n != 4 {
			t.Errorf("%d answers announced, want 4", n)
		}
	case <-time.After(2 * time.Second):
		t.Error("no announcement while other records are recent")
	}
	s.shutdownChan <- true
	s.waitGroup.Wait()
}
