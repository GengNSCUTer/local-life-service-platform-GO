// Command message-probe measures the local stage7 social-hot fixture from
// outbox insertion through the first successful HTTP observation. It never
// creates or joins a Kafka consumer group. Match eventId to the worker trace.
package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

const (
	author        = 20001
	sender        = 20002
	feedAuthor    = 20003
	feedReader    = 20004
	firstReader   = 20005
	readers       = 2
	firstFollower = 30001
	firstBlog     = 100000001
)

type config struct {
	Fanout                                       string `json:",omitempty"`
	Group                                        string
	Followers, Seconds, Rate, SpecialEvery, Port int
	dir                                          string
	startNS                                      int64
}

func (c config) validate() error {
	if c.Fanout != "" && c.Fanout != "split" && c.Fanout != "split-control" {
		return errors.New("choose -fanout split or split-control, or omit for shared")
	}
	if c.Group != "same" && c.Group != "cross" && c.Group != "control" {
		return errors.New("choose -group same, cross or control")
	}
	if c.Followers != 10000 && c.Followers != 100000 {
		return errors.New("choose -followers 10000 or 100000")
	}
	if c.Port < 1024 || c.Port > 65504 || c.Seconds < 2 || c.Seconds > 3600 || c.Rate < 1 || c.Rate > 8 ||
		c.SpecialEvery < 2 || c.SpecialEvery > 3600 || c.startNS < 0 {
		return errors.New("check -port, -seconds (2..3600), -rate (1..8), -special-every (2..3600) and -start-ns")
	}
	return nil
}

func (c config) path(name string) string { return filepath.Join(c.dir, "probe-"+name) }

func (c config) output(name string) (*os.File, error) {
	return os.OpenFile(c.path(name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
}

func (c config) write(name string, value any) error {
	f, err := c.output(name)
	if err != nil {
		return err
	}
	return errors.Join(json.NewEncoder(f).Encode(value), f.Close())
}

func (c config) open() (*sql.DB, error) {
	// Match both the disposable directory and MySQL instance before writing.
	address := fmt.Sprintf("127.0.0.1:%d", c.Port+1)
	database := "hmdp_stage7"
	if c.Fanout != "" {
		database = "hmdp_stage7_social"
		if os.Getenv("SOCIAL_PROFILE_PROJECTION") != "true" {
			return nil, errors.New("split fixture requires static profiles")
		}
	}
	if os.Getenv("MYSQL_DATABASE") != database || os.Getenv("MYSQL_USER") != database ||
		os.Getenv("MYSQL_ADDR") != address || os.Getenv("MYSQL_PASSWORD") == "" {
		return nil, errors.New("only stage7-local.sh loopback fixture credentials are accepted")
	}
	socket := filepath.Join(c.dir, "mysql.sock")
	info, err := os.Lstat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, errors.New("missing stage7 mysql.sock")
	}
	m := mysql.NewConfig()
	m.Net, m.Addr, m.User, m.Passwd, m.DBName = "tcp", address, database, os.Getenv("MYSQL_PASSWORD"), database
	m.Timeout, m.ReadTimeout, m.WriteTimeout = 3*time.Second, 120*time.Second, 10*time.Second
	connector, err := mysql.NewConnector(m)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	var actualSocket, data string
	if err := db.QueryRow("SELECT @@socket,@@datadir").Scan(&actualSocket, &data); err != nil {
		db.Close()
		return nil, err
	}
	if filepath.Clean(actualSocket) != socket || filepath.Clean(data) != filepath.Join(c.dir, "source/mysql") {
		db.Close()
		return nil, errors.New("MySQL socket or datadir does not belong to this stage7 fixture")
	}
	return db, nil
}

func isStageDir(base string) bool {
	ok, _ := filepath.Match("stage7-social-hot.??????", base)
	return ok
}

type event struct {
	ID        string `json:"eventId"`
	Type      string `json:"type"`
	Sender    int    `json:"senderId"`
	Receiver  int    `json:"receiverId"`
	Target    int    `json:"targetId"`
	Partition int    `json:"partition"` // expected only, verify using the actual consumer record
	Seq       int    `json:"seq"`
}

func (c config) plan() []event {
	var events []event
	var hash kafka.Hash
	add := func(e event) {
		e.Seq = len(events) + 1
		e.Target = firstBlog + len(events)
		for n := 0; ; n++ {
			e.ID = fmt.Sprintf("p7-%s-%d-%06d-%d", c.Group, c.Followers, e.Seq, n)
			if hash.Balance(kafka.Message{Key: []byte(e.ID)}, 0, 1, 2) == e.Partition {
				break
			}
		}
		events = append(events, e)
	}
	for i := 0; i < c.Seconds*c.Rate; i++ {
		if i%(c.Rate*c.SpecialEvery) == c.Rate {
			p := 0
			if c.Group == "cross" {
				p = 1
			}
			add(event{Type: "special_post", Sender: author, Partition: p})
		}
		add(event{Type: "like", Sender: sender, Receiver: firstReader + i%readers})
	}
	return events
}

func (c config) subscribers() []int {
	return []int{firstFollower, firstFollower + c.Followers/2, firstFollower + c.Followers - 1}
}

func (c config) users() []int {
	var users []int
	for u := feedAuthor; u < firstReader+readers; u++ {
		users = append(users, u)
	}
	return append(users, c.subscribers()...)
}

func execute() error {
	if len(os.Args) < 2 {
		return errors.New("usage: message-probe seed-users|seed|run|audit|observe|snapshot|backlog [flags]")
	}
	if os.Args[1] == "backlog" {
		return backlog(os.Args[2:])
	}
	var c config
	workers := flag.Int("workers", 0, "snapshot only: expected number of Kafka owners, 1 or 3")
	flag.StringVar(&c.Fanout, "fanout", "", "split or split-control for dedicated Social schema")
	flag.StringVar(&c.Group, "group", "", "control, same, cross")
	flag.IntVar(&c.Followers, "followers", 0, "10000 or 100000")
	flag.IntVar(&c.Seconds, "seconds", 900, "load interval in seconds")
	flag.IntVar(&c.Rate, "rate", 4, "ordinary messages per second")
	flag.IntVar(&c.SpecialEvery, "special-every", 30, "interval in seconds, first special halfway before t=1s")
	flag.IntVar(&c.Port, "port", 0, "local stage7 gateway base port")
	flag.StringVar(&c.dir, "dir", "", "stage7 working directory")
	flag.Int64Var(&c.startNS, "start-ns", 0, "run and observe: Unix nanoseconds shared with SOCIAL_HOT_START_NS")
	if err := flag.CommandLine.Parse(os.Args[2:]); err != nil {
		return err
	}
	if flag.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	if err := c.validate(); err != nil {
		return err
	}
	info, err := os.Lstat(c.dir)
	if err != nil || !filepath.IsAbs(c.dir) || !info.IsDir() || info.Mode().Perm()&0077 != 0 ||
		!isStageDir(filepath.Base(c.dir)) {
		return errors.New("-dir must be the private absolute stage7-social-hot.<suffix> working directory")
	}
	if os.Args[1] == "seed-users" {
		if c.Fanout == "" {
			return errors.New("only split fixtures require a separate User seed")
		}
		accounts := c
		accounts.Fanout = ""
		db, err := accounts.open()
		if err != nil {
			return err
		}
		defer db.Close()
		return accounts.seedUsers(db)
	}
	if os.Args[1] != "seed" {
		raw, err := os.ReadFile(c.path("fixture.json"))
		if err != nil {
			return err
		}
		var seeded config
		if json.Unmarshal(raw, &seeded) != nil || seeded.Fanout != c.Fanout || seeded.Group != c.Group || seeded.Followers != c.Followers || seeded.Seconds != c.Seconds ||
			seeded.Rate != c.Rate || seeded.SpecialEvery != c.SpecialEvery || seeded.Port != c.Port {
			return errors.New("probe arguments do not match this fixture")
		}
	}
	switch os.Args[1] {
	case "observe":
		return c.observeKafka(0)
	case "snapshot":
		if *workers != 1 && *workers != 3 {
			return errors.New("snapshot requires -workers 1 or 3")
		}
		return c.observeKafka(*workers)
	}
	db, err := c.open()
	if err != nil {
		return err
	}
	defer db.Close()
	if os.Args[1] == "seed" {
		return c.seed(db)
	}
	switch os.Args[1] {
	case "run":
		return c.run(db)
	case "audit":
		return c.audit(db)
	default:
		return errors.New("unknown command, choose seed-users, seed, run, audit, observe or snapshot")
	}
}

func main() {
	if err := execute(); err != nil {
		fmt.Fprintln(os.Stderr, "message-probe:", err)
		os.Exit(1)
	}
}
