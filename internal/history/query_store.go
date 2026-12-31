package history

import (
	"embed"
	"fmt"

	"github.com/boringsql/queries"
)

//go:embed sql/*.sql
var sqlFS embed.FS

var queryStore *queries.QueryStore

func init() {
	queryStore = queries.NewQueryStore()
	if err := queryStore.LoadFromEmbed(sqlFS, "sql"); err != nil {
		panic(fmt.Sprintf("failed to load embedded history SQL: %v", err))
	}
}

// hq returns the raw SQLite SQL for a named query. Positional ? placeholders
// are kept as written; the queries package is used as the SQL file loader.
func hq(name string) string {
	return queryStore.MustHaveQuery(name).RawQuery()
}

func kindQuery(base string, tag SnapshotKindTag) string {
	return base + "-" + tag.String()
}
