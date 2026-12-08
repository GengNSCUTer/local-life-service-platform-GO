package database

import (
	"database/sql"
	"errors"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type Config struct {
	Addr         string `json:",default=127.0.0.1:23306"`
	User         string `json:",default=hmdp"`
	Password     string `json:",optional"`
	Database     string `json:",default=hmdp"`
	MaxOpenConns int    `json:",default=20,range=[1:]"`
}

func Open(c Config) (*gorm.DB, *sql.DB, error) {
	mysqlConfig := mysqldriver.NewConfig()
	mysqlConfig.Net, mysqlConfig.Addr = "tcp", c.Addr
	mysqlConfig.User, mysqlConfig.Passwd, mysqlConfig.DBName = c.User, c.Password, c.Database
	mysqlConfig.ParseTime, mysqlConfig.Loc, mysqlConfig.Timeout = true, time.UTC, 3*time.Second
	connector, err := mysqldriver.NewConnector(mysqlConfig)
	if err != nil {
		return nil, nil, err
	}
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(c.MaxOpenConns)
	pool.SetMaxIdleConns(min(10, c.MaxOpenConns))
	pool.SetConnMaxLifetime(5 * time.Minute)
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool, SkipInitializeWithVersion: true}), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		return nil, nil, errors.Join(err, pool.Close())
	}
	return db, pool, nil
}
