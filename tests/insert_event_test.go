package core_test

import (
	"fmt"
	"testing"

	core "github.com/virtual-db/vdb-core"
	"github.com/virtual-db/vdb-core/internal/payloads"
)

// vdb.record.inserted names the rows that were stored and no others.
func TestRecordInsertedOnlyStoredRows(t *testing.T) {
	e := newEventEnv(t, func(_ string, p any) string {
		pl := p.(payloads.WriteInsertPayload)
		if len(pl.Images) != len(pl.Rows) || len(pl.Results) != len(pl.Rows) {
			return fmt.Sprintf("%d rows, %d images, %d results", len(pl.Rows), len(pl.Images), len(pl.Results))
		}
		out := ""
		for i, r := range pl.Rows {
			if pl.Results[i].Err != nil || string(pl.Images[i][0]) != string(img(5+i*2)) {
				return "a refused row, or another row's image"
			}
			out += string(r[1].B) + " "
		}
		return out
	}, "vdb.record.inserted")
	e.run()
	s := e.session(1)
	stmt(t, s, core.PerTransaction)
	insert := func(refused []bool, ids ...int) {
		t.Helper()
		var rows []core.Row
		var ims [][]core.KeyImage
		for _, id := range ids {
			rows, ims = append(rows, row(id, fmt.Sprint("r", id))), append(ims, images(id))
		}
		res, err := s.Insert(e.users, rows, ims)
		if err != nil || len(res) != len(ids) {
			t.Fatal(res, err)
		}
		for i, r := range res {
			if (r.Err != nil) != refused[i] {
				t.Fatalf("row %d: %v", ids[i], r.Err)
			}
		}
	}
	insert([]bool{true}, 1)
	e.want("a duplicate of a Source row")
	insert([]bool{false, true, true, false}, 5, 1, 5, 7)
	e.want("two of four rows refused", "r5 r7 ")
	insert([]bool{true}, 5)
	e.want("a duplicate of a stored row")
}
