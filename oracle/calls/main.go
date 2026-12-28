// Цель для сверки звонков: маленький SFU с сигналингом LiveKit на pion. Комнаты пересылают звук и камеру соседям, в режиме
// agent собеседник отвечает на речь. Стенд SmallWebRTC — готовый, stand/voice.
//
//	calls ПОРТ CERT.pem KEY.pem
//	calls hop ПОРТ СТЕНД CERT.pem KEY.pem — стенд за прокси: /hop/N/… перенаправляет N раз, /away/… — на чужой хост
//	calls turn АДРЕС ПОРТ ПОРТ-TLS CERT.pem KEY.pem — TURN на UDP, TCP и TLS, пользователь u, пароль p
package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livekit/protocol/livekit"
	"github.com/pion/turn/v5"
	"github.com/pion/webrtc/v4"
	pmedia "github.com/pion/webrtc/v4/pkg/media"
	"google.golang.org/protobuf/proto"
)

var (
	port     string
	upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	roomsMu  sync.Mutex
	rooms    = map[string]*room{}
	ids      atomic.Int64
	silence  = []byte{0xf8, 0xff, 0xfe}
	speech   [][]byte
	api      *webrtc.API
	api6     *webrtc.API // только кандидаты IPv6: режим agent6
	apiTCP   *webrtc.API // только TCP на одном порту, как LiveKit с force_tcp: режимы на tcp
	stats    struct{ calls, refused, leaves, drops, pings atomic.Int64 }
)

type room struct {
	mu      sync.Mutex
	members map[string]*member
}

// claims — что просит план: комната и поведение сервера.
type claims struct {
	Exp  int64  `json:"exp"`
	Room string `json:"room"`
	Mode string `json:"mode"`
}

type member struct {
	sid      string
	c        claims
	r        *room
	ws       *websocket.Conn
	wmu      sync.Mutex
	sub, pub *webrtc.PeerConnection
	mu       sync.Mutex
	remote   map[*webrtc.PeerConnection]bool
	pending  map[*webrtc.PeerConnection][]webrtc.ICECandidateInit
	busy     bool // offer подписчику ещё без ответа
	again    bool
	asked    []*livekit.TrackInfo
	tracks   map[string]*outTrack
	closed   chan struct{}
	once     sync.Once
}

type outTrack struct {
	info  *livekit.TrackInfo
	local *webrtc.TrackLocalStaticRTP
}

func (m *member) send(r *livekit.SignalResponse) {
	b, _ := proto.Marshal(r)
	m.wmu.Lock()
	defer m.wmu.Unlock()
	_ = m.ws.WriteMessage(websocket.BinaryMessage, b)
}

func (m *member) info() *livekit.ParticipantInfo {
	p := &livekit.ParticipantInfo{Sid: m.sid, Identity: m.sid, State: livekit.ParticipantInfo_ACTIVE}
	for _, t := range m.tracks {
		p.Tracks = append(p.Tracks, t.info)
	}
	return p
}

func (m *member) newPC(target livekit.SignalTarget) *webrtc.PeerConnection {
	use := api
	if m.c.Mode == "agent6" {
		use = api6
	}
	if strings.HasSuffix(m.c.Mode, "tcp") {
		use = apiTCP
	}
	pc, err := use.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		log.Fatal(err)
	}
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		j, _ := json.Marshal(c.ToJSON())
		m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Trickle{Trickle: &livekit.TrickleRequest{CandidateInit: string(j), Target: target}}})
	})
	return pc
}

// negotiate шлёт подписчику новый offer; пока прежний без ответа — откладывает.
func (m *member) negotiate() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.busy {
		m.again = true
		return
	}
	o, err := m.sub.CreateOffer(nil)
	if err != nil || m.sub.SetLocalDescription(o) != nil {
		return
	}
	m.busy = true
	m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Offer{Offer: &livekit.SessionDescription{Type: "offer", Sdp: o.SDP}}})
}

func (m *member) candidate(pc *webrtc.PeerConnection, init webrtc.ICECandidateInit) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.remote[pc] {
		_ = pc.AddICECandidate(init)
	} else {
		m.pending[pc] = append(m.pending[pc], init)
	}
}

func (m *member) remoteSet(pc *webrtc.PeerConnection) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remote[pc] = true
	for _, c := range m.pending[pc] {
		_ = pc.AddICECandidate(c)
	}
	delete(m.pending, pc)
}

// listen даёт подписчику дорожку соседа. mode silent — сосед объявлен, но звука нет.
func (m *member) listen(t *outTrack) {
	if m.c.Mode == "silent" {
		return
	}
	s, err := m.sub.AddTrack(t.local)
	if err != nil {
		return
	}
	go func() {
		b := make([]byte, 1500)
		for {
			if _, _, err := s.Read(b); err != nil {
				return
			}
		}
	}()
	m.negotiate()
}

func (r *room) others(m *member) []*member {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*member
	for _, o := range r.members {
		if o != m {
			out = append(out, o)
		}
	}
	return out
}

func (m *member) announce(p *livekit.ParticipantInfo) {
	for _, o := range m.r.others(m) {
		o.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Update{Update: &livekit.ParticipantUpdate{Participants: []*livekit.ParticipantInfo{p}}}})
	}
}

// published — пришла дорожка участника: объявить и раздать соседям.
func (m *member) published(remote *webrtc.TrackRemote) {
	m.mu.Lock()
	var info *livekit.TrackInfo
	for i, a := range m.asked {
		if (a.Type == livekit.TrackType_VIDEO) == (remote.Kind() == webrtc.RTPCodecTypeVideo) {
			info = a
			m.asked = append(m.asked[:i:i], m.asked[i+1:]...)
			break
		}
	}
	m.mu.Unlock()
	if info == nil {
		return
	}
	local, err := webrtc.NewTrackLocalStaticRTP(remote.Codec().RTPCodecCapability, info.Sid, m.sid+"|"+info.Sid)
	if err != nil {
		return
	}
	t := &outTrack{info: info, local: local}
	m.r.mu.Lock()
	m.tracks[info.Sid] = t
	p := m.info()
	m.r.mu.Unlock()
	if strings.HasPrefix(m.c.Mode, "agent") {
		go m.agent(remote)
		return
	}
	m.announce(p)
	for _, o := range m.r.others(m) {
		o.listen(t)
	}
	for {
		pkt, _, err := remote.ReadRTP()
		if err != nil {
			return
		}
		pkt.Extension, pkt.Extensions = false, nil
		_ = local.WriteRTP(pkt)
	}
}

// agent отвечает речью через 80 мс после конца речи клиента, как stand/voice.
func (m *member) agent(remote *webrtc.TrackRemote) {
	track, _ := webrtc.NewTrackLocalStaticSample(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2}, "TR_agent", "PA_agent|TR_agent")
	if _, err := m.sub.AddTrack(track); err != nil {
		return
	}
	m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Update{Update: &livekit.ParticipantUpdate{Participants: []*livekit.ParticipantInfo{{
		Sid: "PA_agent", State: livekit.ParticipantInfo_ACTIVE, Tracks: []*livekit.TrackInfo{{Sid: "TR_agent", Type: livekit.TrackType_AUDIO}}}}}}})
	m.negotiate()
	var mu sync.Mutex
	var play [][]byte
	go func() {
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-m.closed:
				return
			case <-t.C:
			}
			f := silence
			mu.Lock()
			if len(play) > 0 {
				f, play = play[0], play[1:]
			}
			mu.Unlock()
			_ = track.WriteSample(pmedia.Sample{Data: f, Duration: 20 * time.Millisecond})
		}
	}()
	loud, last := false, time.Time{}
	for {
		p, _, err := remote.ReadRTP()
		if err != nil {
			return
		}
		if len(p.Payload) > 3 {
			loud, last = true, time.Now()
		} else if loud && time.Since(last) >= 70*time.Millisecond {
			loud = false
			time.AfterFunc(80*time.Millisecond, func() { mu.Lock(); play = speech[:30]; mu.Unlock() })
		}
	}
}

func (m *member) close() {
	m.once.Do(func() {
		close(m.closed)
		m.r.mu.Lock()
		delete(m.r.members, m.sid)
		m.r.mu.Unlock()
		m.announce(&livekit.ParticipantInfo{Sid: m.sid, State: livekit.ParticipantInfo_DISCONNECTED})
		_ = m.ws.Close()
		_ = m.sub.Close()
		_ = m.pub.Close()
	})
}

func rtc(w http.ResponseWriter, r *http.Request) {
	var c claims
	parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), ".")
	if len(parts) == 3 {
		b, _ := base64.RawURLEncoding.DecodeString(parts[1])
		_ = json.Unmarshal(b, &c)
	}
	if c.Room == "" || c.Mode == "denied" {
		stats.refused.Add(1)
		http.Error(w, "no", http.StatusUnauthorized)
		return
	}
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	stats.calls.Add(1)
	roomsMu.Lock()
	rm := rooms[c.Room]
	if rm == nil {
		rm = &room{members: map[string]*member{}}
		rooms[c.Room] = rm
	}
	roomsMu.Unlock()
	m := &member{sid: fmt.Sprintf("PA_%d", ids.Add(1)), c: c, r: rm, ws: ws, remote: map[*webrtc.PeerConnection]bool{}, pending: map[*webrtc.PeerConnection][]webrtc.ICECandidateInit{},
		tracks: map[string]*outTrack{}, closed: make(chan struct{})}
	m.sub, m.pub = m.newPC(livekit.SignalTarget_SUBSCRIBER), m.newPC(livekit.SignalTarget_PUBLISHER)
	defer m.close()
	m.pub.OnTrack(func(t *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { m.published(t) })
	join := &livekit.JoinResponse{Participant: m.info(), SubscriberPrimary: true, PingInterval: 1, PingTimeout: 5}
	var ready []*outTrack
	rm.mu.Lock()
	for _, o := range rm.members {
		join.OtherParticipants = append(join.OtherParticipants, o.info())
		for _, t := range o.tracks {
			ready = append(ready, t)
		}
	}
	rm.members[m.sid] = m
	rm.mu.Unlock()
	m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Join{Join: join}})
	// У LiveKit канал данных подписчика есть всегда: соединение не ждёт первой дорожки.
	_, _ = m.sub.CreateDataChannel("_reliable", nil)
	m.negotiate()
	for _, t := range ready {
		m.listen(t)
	}
	if c.Mode == "drop" {
		time.AfterFunc(2*time.Second, func() { stats.drops.Add(1); m.close() })
	}
	if c.Mode == "bye" {
		time.AfterFunc(2*time.Second, func() { m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Leave{Leave: &livekit.LeaveRequest{}}}) })
	}
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var q livekit.SignalRequest
		if proto.Unmarshal(data, &q) != nil {
			continue
		}
		switch x := q.Message.(type) {
		case *livekit.SignalRequest_AddTrack:
			t := &livekit.TrackInfo{Sid: fmt.Sprintf("TR_%d", ids.Add(1)), Type: x.AddTrack.Type, Name: x.AddTrack.Name, Source: x.AddTrack.Source}
			m.mu.Lock()
			m.asked = append(m.asked, t)
			m.mu.Unlock()
			m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_TrackPublished{TrackPublished: &livekit.TrackPublishedResponse{Cid: x.AddTrack.Cid, Track: t}}})
		case *livekit.SignalRequest_Offer:
			if err := m.pub.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: x.Offer.Sdp}); err != nil {
				log.Print("publisher offer: ", err)
				return
			}
			m.remoteSet(m.pub)
			a, err := m.pub.CreateAnswer(nil)
			if err != nil || m.pub.SetLocalDescription(a) != nil {
				return
			}
			m.send(&livekit.SignalResponse{Message: &livekit.SignalResponse_Answer{Answer: &livekit.SessionDescription{Type: "answer", Sdp: a.SDP}}})
		case *livekit.SignalRequest_Answer:
			if err := m.sub.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: x.Answer.Sdp}); err != nil {
				log.Print("subscriber answer: ", err)
				return
			}
			m.remoteSet(m.sub)
			m.mu.Lock()
			m.busy = false
			again := m.again
			m.again = false
			m.mu.Unlock()
			if again {
				m.negotiate()
			}
		case *livekit.SignalRequest_Trickle:
			var init webrtc.ICECandidateInit
			_ = json.Unmarshal([]byte(x.Trickle.CandidateInit), &init)
			if x.Trickle.Target == livekit.SignalTarget_SUBSCRIBER {
				m.candidate(m.sub, init)
			} else {
				m.candidate(m.pub, init)
			}
		case *livekit.SignalRequest_PingReq:
			stats.pings.Add(1)
		case *livekit.SignalRequest_Leave:
			stats.leaves.Add(1)
			return
		}
	}
}

// inTurn разводит участников комнаты: каждому своё время, считая от первого. Тогда и срывы их звонков идут по очереди.
var turns = struct {
	sync.Mutex
	next map[string]time.Time
}{next: map[string]time.Time{}}

func inTurn(room string, apart time.Duration) time.Time {
	turns.Lock()
	defer turns.Unlock()
	at, seen := turns.next[room]
	if !seen {
		at = time.Now().Add(apart)
	}
	turns.next[room] = at.Add(apart)
	return at
}

// token: ?room=&mode=&ttl= → {"token","url"}; status=500 и empty=1 — отказы, apart=300 — ответы участникам комнаты по очереди через 300 мс.
// real — за /rtc стоит настоящий LiveKit (LIVEKIT_ADDR, ключ LIVEKIT_API_KEY и LIVEKIT_API_SECRET), а не учебный SFU.
func real() bool { return os.Getenv("LIVEKIT_ADDR") != "" }

func realToken(room, who string, ttl int) string {
	b, _ := json.Marshal(map[string]any{"iss": os.Getenv("LIVEKIT_API_KEY"), "sub": who, "nbf": time.Now().Unix() - 5, "exp": time.Now().Unix() + int64(ttl),
		"video": map[string]any{"room": room, "roomJoin": true, "roomCreate": true, "canPublish": true, "canSubscribe": true, "canPublishData": true}})
	text := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + base64.RawURLEncoding.EncodeToString(b)
	h := hmac.New(sha256.New, []byte(os.Getenv("LIVEKIT_API_SECRET")))
	h.Write([]byte(text))
	return text + "." + base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func token(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if ms, _ := strconv.Atoi(q.Get("apart")); ms > 0 {
		time.Sleep(time.Until(inTurn(q.Get("room"), time.Duration(ms)*time.Millisecond)))
	}
	if s, _ := strconv.Atoi(q.Get("status")); s != 0 {
		w.WriteHeader(s)
		return
	}
	id := strconv.FormatInt(ids.Add(1), 10)
	name := q.Get("room")
	if name == "" {
		name = "own" + id
	}
	ttl, _ := strconv.Atoi(q.Get("ttl"))
	if ttl == 0 {
		ttl = 3600
	}
	if real() {
		// Голосу нужен агент: его приводит stand/ws вместе с токеном, каждому звонку своя комната.
		if q.Get("mode") == "agent" {
			u, _ := url.Parse(os.Getenv("AGENT_STAND"))
			r.URL.Path, r.URL.RawQuery = "/api/livekit-token", "room=call"+id
			httputil.NewSingleHostReverseProxy(u).ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		tok := realToken(name, "user-"+id, ttl)
		if q.Get("mode") == "denied" {
			tok += "x"
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"token": tok, "url": "wss://localhost:" + port, "id": id})
		return
	}
	b, _ := json.Marshal(claims{Exp: time.Now().Unix() + int64(ttl), Room: name, Mode: q.Get("mode")})
	tok := "e30." + base64.RawURLEncoding.EncodeToString(b) + ".s"
	if q.Get("empty") != "" {
		tok = ""
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"token": tok, "url": "wss://localhost:" + port, "id": id})
}

// game — сессия игры: сообщение start и тишина до закрытия.
func game(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	q := r.URL.Query()
	_ = ws.WriteJSON(map[string]string{"type": "start", "room": q.Get("room") + url.QueryEscape("/я"), "mode": q.Get("mode")})
	for {
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
	}
}

func relay(ip, port, tlsPort, cert, key string) {
	udp, err := net.ListenPacket("udp4", ip+":"+port)
	if err != nil {
		log.Fatal(err)
	}
	tcp, err := net.Listen("tcp4", ip+":"+port)
	if err != nil {
		log.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		log.Fatal(err)
	}
	secure, err := tls.Listen("tcp4", "0.0.0.0:"+tlsPort, &tls.Config{Certificates: []tls.Certificate{pair}})
	if err != nil {
		log.Fatal(err)
	}
	gen := &turn.RelayAddressGeneratorStatic{RelayAddress: net.ParseIP(ip), Address: ip}
	secret := turn.GenerateAuthKey("u", "calls", "p")
	if _, err := turn.NewServer(turn.ServerConfig{Realm: "calls",
		AuthHandler:       func(ra *turn.RequestAttributes) (string, []byte, bool) { return ra.Username, secret, ra.Username == "u" },
		PacketConnConfigs: []turn.PacketConnConfig{{PacketConn: udp, RelayAddressGenerator: gen}},
		ListenerConfigs:   []turn.ListenerConfig{{Listener: tcp, RelayAddressGenerator: gen}, {Listener: secure, RelayAddressGenerator: gen}}}); err != nil {
		log.Fatal(err)
	}
	select {}
}

func hop(port, stand, cert, key string) {
	to, _ := url.Parse("https://localhost:" + stand)
	back := httputil.NewSingleHostReverseProxy(to)
	back.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	mux := http.NewServeMux()
	mux.Handle("/", back)
	mux.HandleFunc("/hop/{n}/{token}", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.PathValue("n"))
		next := "../../api/v1/public/embed/turn-credentials/" + r.PathValue("token")
		if n > 1 {
			next = fmt.Sprintf("/hop/%d/%s", n-1, r.PathValue("token"))
		}
		w.Header().Set("Location", next) // http.Redirect сделал бы адрес абсолютным
		w.WriteHeader([]int{301, 302, 303, 307, 308}[n%5])
	})
	mux.HandleFunc("/away/{token}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://127.0.0.1:"+port+"/api/v1/public/embed/turn-credentials/"+r.PathValue("token"), 302)
	})
	log.Fatal(http.ListenAndServeTLS(":"+port, cert, key, mux))
}

func main() {
	if os.Args[1] == "turn" {
		relay(os.Args[2], os.Args[3], os.Args[4], os.Args[5], os.Args[6])
	}
	if os.Args[1] == "hop" {
		hop(os.Args[2], os.Args[3], os.Args[4], os.Args[5])
	}
	port = os.Args[1]
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		log.Fatal(err)
	}
	api = webrtc.NewAPI(webrtc.WithMediaEngine(m))
	six := webrtc.SettingEngine{}
	six.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP6})
	api6 = webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithSettingEngine(six))
	number, _ := strconv.Atoi(port)
	shared, err := net.ListenTCP("tcp4", &net.TCPAddr{Port: number + 20})
	if err != nil {
		log.Fatal(err)
	}
	only := webrtc.SettingEngine{}
	only.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeTCP4})
	only.SetICETCPMux(webrtc.NewICETCPMux(nil, shared, 32))
	apiTCP = webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithSettingEngine(only))
	b, err := os.ReadFile(os.Getenv("SPEECH"))
	if err != nil {
		log.Fatal(err)
	}
	speech = readOgg(b)
	mux := http.NewServeMux()
	if real() {
		mux.Handle("/rtc", httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: os.Getenv("LIVEKIT_ADDR")}))
	} else {
		mux.HandleFunc("/rtc", rtc)
	}
	mux.HandleFunc("/token", token)
	mux.HandleFunc("/game", game)
	mux.HandleFunc("/report", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]int64{"calls": stats.calls.Load(), "refused": stats.refused.Load(), "leaves": stats.leaves.Load(), "drops": stats.drops.Load()})
	})
	log.Fatal(http.ListenAndServeTLS(":"+port, os.Args[2], os.Args[3], mux))
}

func readOgg(data []byte) [][]byte {
	var out [][]byte
	var packet []byte
	for len(data) >= 27 && string(data[:4]) == "OggS" {
		n := int(data[26])
		body := data[27+n:]
		for _, l := range data[27 : 27+n] {
			packet = append(packet, body[:l]...)
			body = body[l:]
			if l < 255 {
				if !strings.HasPrefix(string(packet), "Opus") {
					out = append(out, packet)
				}
				packet = nil
			}
		}
		data = body
	}
	return out
}
