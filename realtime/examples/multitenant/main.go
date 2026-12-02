// Multitenant shows tenant isolation for a SaaS dashboard: every tenant's
// devices share one "orders" table and one SSE endpoint, yet each only ever
// sees its own organisation's rows.
//
//	go run ./examples/multitenant
//
//	member     same org rows, without the card number   (row + column rules)
//	billing    same org rows, every column              (inherits member)
//	superadmin every org                                 (support staff)
//
// It also shows client side filters (status=eq.paid), the protection
// against filtering on hidden columns, and WithOnConnect rejecting
// suspended tenants before a subscription is created.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"ella.to/sqlite"
	"ella.to/sse"

	realtime "ella.to/sqlite/realtime"
	"ella.to/sqlite/realtime/client"
)

var secret = []byte("multitenant-demo-secret-0123456789")

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir, err := os.MkdirTemp("", "multitenant-demo")
	check(err)
	defer os.RemoveAll(dir)
	db, err := sqlite.New(ctx, sqlite.WithFile(filepath.Join(dir, "saas.db")))
	check(err)
	defer db.Close()
	check(sqlite.RunScript(ctx, db, `
		CREATE TABLE orders (
			id           INTEGER PRIMARY KEY,
			org_id       TEXT    NOT NULL,
			customer     TEXT    NOT NULL,
			amount_cents INTEGER NOT NULL,
			status       TEXT    NOT NULL DEFAULT 'pending',
			card_last4   TEXT
		) STRICT;
		CREATE INDEX orders_org ON orders(org_id);`))

	engine, err := realtime.New(ctx, db)
	check(err)
	defer engine.Close()
	check(engine.Track(ctx, "orders"))

	// --- the security model -------------------------------------------------
	sameOrg := realtime.Eq("org_id", realtime.Claim("org")) // org comes from the JWT

	check(engine.AddPolicy("orders", realtime.Policy{
		Name:    "members see their org, no card data",
		Roles:   []string{"member"},
		Rule:    sameOrg,
		Columns: []string{"org_id", "customer", "amount_cents", "status"},
	}))
	check(engine.AddPolicy("orders", realtime.Policy{
		Name:  "billing sees their org, all columns",
		Roles: []string{"billing"},
		Rule:  sameOrg,
	}))
	check(engine.AddPolicy("orders", realtime.Policy{
		Name:  "support sees everything",
		Roles: []string{"superadmin"},
	}))
	check(engine.DefineRole("billing", "member"))

	handler := engine.Handler(&realtime.JWT{Secret: secret},
		// runs after authentication, before the subscription exists
		realtime.WithOnConnect(func(r *http.Request, p *realtime.Principal, req *realtime.Request) error {
			if p.Claim("suspended") == true {
				return fmt.Errorf("%w: tenant %v is suspended", realtime.ErrForbidden, p.Claim("org"))
			}
			return nil
		}),
	)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	srv := &http.Server{Handler: handler}
	go srv.Serve(ln)
	defer srv.Close()
	url := "http://" + ln.Addr().String()

	// --- devices --------------------------------------------------------------
	type device struct {
		name, org, role string
		query           *client.Query
	}
	devices := []device{
		{"alice", "acme", "member", client.NewQuery().Table("orders")},
		{"bob", "acme", "billing", client.NewQuery().Table("orders")},
		// carol only wants paid orders: a client filter, on a visible column
		{"carol", "globex", "member", client.NewQuery().Table("orders").Where("orders", "status", "eq", "paid")},
		{"root", "", "superadmin", client.NewQuery().Table("orders")},
	}

	var (
		mu       sync.Mutex
		received = map[string][]string{}
		wg       sync.WaitGroup
	)
	for _, d := range devices {
		stream, err := client.Subscribe(ctx, url, d.query, client.WithToken(token(d.name, d.org, d.role, false)))
		check(err)
		_, err = stream.Next() // ready
		check(err)
		wg.Go(func() {
			defer stream.Close()
			for {
				ev, err := stream.NextChange()
				if err != nil {
					return
				}
				mu.Lock()
				received[d.name] = append(received[d.name], fmt.Sprintf("%-6s %s", ev.Type, strings.ReplaceAll(string(ev.Record), `"`, "")))
				mu.Unlock()
			}
		})
	}

	// --- rejected subscriptions ----------------------------------------------
	try := func(label string, q *client.Query, tok string) {
		s, err := client.Subscribe(ctx, url, q, client.WithToken(tok), client.WithRetry(1, 0))
		if err == nil {
			_, err = s.Next()
			s.Close()
		}
		if se, ok := errors.AsType[*sse.StatusError](err); ok {
			fmt.Printf("%-44s -> %d %s", label, se.Code, se.Body)
		}
	}
	fmt.Println("rejected subscriptions:")
	try("member filtering on hidden card_last4", client.NewQuery().Table("orders").Where("orders", "card_last4", "eq", "4242"), token("alice", "acme", "member", false))
	try("suspended tenant", client.NewQuery().Table("orders"), token("eve", "initech", "member", true))
	try("guest role without any policy", client.NewQuery().Table("orders"), token("gus", "acme", "guest", false))

	// --- writes ---------------------------------------------------------------
	write := func(sql string, args ...any) {
		check(engine.Write(ctx, func(ctx context.Context, conn *sqlite.Conn) error {
			stmt, err := conn.Prepare(ctx, sql, args...)
			if err != nil {
				return err
			}
			_, err = stmt.Step()
			return err
		}))
	}
	write(`INSERT INTO orders (org_id, customer, amount_cents, card_last4) VALUES ('acme', 'Wile E.', 1999, '4242')`)
	write(`INSERT INTO orders (org_id, customer, amount_cents, card_last4) VALUES ('globex', 'Hank S.', 5000, '1111')`)
	write(`UPDATE orders SET status = 'paid' WHERE id = 1`)
	write(`UPDATE orders SET status = 'paid' WHERE id = 2`) // carol: enters her filter -> INSERT

	time.Sleep(300 * time.Millisecond)
	cancel()
	wg.Wait()

	for _, d := range devices {
		fmt.Printf("\n%s (%s, org=%q) received:\n", d.name, d.role, d.org)
		for _, line := range received[d.name] {
			fmt.Println("   ", line)
		}
	}
}

func token(sub, org, role string, suspended bool) string {
	t, err := realtime.SignJWT(secret, map[string]any{
		"sub": sub, "org": org, "roles": []string{role}, "suspended": suspended,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	check(err)
	return t
}

func check(err error) {
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
