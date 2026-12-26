module github.com/virtual-db/vdb-core

go 1.27.4

require (
	github.com/AnqorDX/dispatch v0.0.1-alpha-1
	github.com/AnqorDX/pipeline v0.0.1-alpha-1
	github.com/tidwall/btree v1.8.2
	github.com/virtual-db/vdb-core/types v0.0.0
	gopkg.in/yaml.v3 v3.0.1
)

replace github.com/virtual-db/vdb-core/types => ./types
