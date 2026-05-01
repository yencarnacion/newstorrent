run:
	go run -buildvcs=false .

build:
	go build -buildvcs=false -o newstorrent .

test:
	go test ./... -v
