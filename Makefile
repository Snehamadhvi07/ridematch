PG_BIN ?= /opt/homebrew/opt/postgresql@17/bin
PGDATA := .pgdata
PGPORT := 5433

.PHONY: db-up db-down proto test build run demo clean

# Local PostgreSQL on port 5433 with its data in ./.pgdata (no system service).
db-up:
	@if [ ! -d $(PGDATA) ]; then $(PG_BIN)/initdb -D $(PGDATA) -U ridematch --auth=trust -E UTF8 >/dev/null; fi
	$(PG_BIN)/pg_ctl -D $(PGDATA) -o "-p $(PGPORT) -k /tmp" -l $(PGDATA)/server.log start
	@sleep 1
	-$(PG_BIN)/createdb -h localhost -p $(PGPORT) -U ridematch ridematch 2>/dev/null
	-$(PG_BIN)/createdb -h localhost -p $(PGPORT) -U ridematch ridematch_test 2>/dev/null

db-down:
	$(PG_BIN)/pg_ctl -D $(PGDATA) stop

proto:
	PATH="$$HOME/go/bin:$$PATH" protoc -I proto \
		--go_out=gen --go_opt=paths=source_relative \
		--go-grpc_out=gen --go-grpc_opt=paths=source_relative \
		ridematch/v1/ridematch.proto

test:
	go test -race ./...

build:
	go build -o bin/server ./cmd/server
	go build -o bin/demo ./cmd/demo

run: build
	./bin/server

# Needs the server running (make run) in another terminal.
demo: build
	redis-cli del drivers:locations drivers:available >/dev/null
	./bin/demo

clean:
	rm -rf bin
