// Package core_test — tests/storage_test.go
//
// A second Storage, written against the public interface only, the way an
// engine's would be. TestMain runs every test of this package on the core's
// own storage and then on this one, so the merge, the write rules, savepoints,
// isolation and the change set are shown to need nothing but the interface.
//
// It is deliberately naive: every view is a list of writes replayed into maps.
package core_test

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	core "github.com/virtual-db/vdb-core"
)

var otherStorage bool

func TestMain(m *testing.M) {
	flag.Parse()
	code := m.Run()
	if code == 0 && flag.Lookup("test.bench").Value.String() == "" {
		fmt.Println("again, on a Storage the engine supplies:")
		otherStorage = true
		code = m.Run()
	}
	os.Exit(code)
}

// Storage makes sourceServer a StorageProvider.
func (s *sourceServer) Storage() core.Storage {
	if !otherStorage {
		return nil
	}
	return &listStorage{open: map[*listTx]bool{}}
}

type listStorage struct {
	mu        sync.Mutex
	committed []*core.Write
	seq       uint64
	open      map[*listTx]bool
}

type listTx struct {
	s    *listStorage
	snap []*core.Write
	own  []*core.Write
}

func (s *listStorage) Begin(core.SessionInfo) core.StorageTx {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &listTx{s: s}
	s.open[t] = true
	return t
}

func (s *listStorage) Restore(ws []*core.Write, seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed, s.seq = append(slices.Clone(s.committed), ws...), seq
	return nil
}

func (s *listStorage) latest() []*core.Write {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.committed
}

func (s *listStorage) Bytes() uint64 { return 0 }

func (s *listStorage) Stats() core.DeltaStats {
	st := core.DeltaStats{Seq: s.seq}
	r := s.Committed()
	for _, id := range r.Tables() {
		ts := core.TableStats{Table: id}
		r.Rows(id, func(core.DeltaRowInfo) bool { ts.DeltaRows++; return true })
		r.Touched(id, func(core.TouchedInfo) bool { ts.TouchedKeys++; return true })
		st.Tables = append(st.Tables, ts)
	}
	return st
}

func (s *listStorage) Committed() core.DeltaReader { return listReader(s.latest()) }

type listReader []*core.Write

func (l listReader) Tables() (out []core.TableID) {
	for _, w := range l {
		if !slices.Contains(out, w.Table) {
			out = append(out, w.Table)
		}
	}
	return out
}

func (l listReader) Rows(t core.TableID, fn func(core.DeltaRowInfo) bool) {
	for _, r := range play(t, l).sorted(-1) {
		if !fn(core.DeltaRowInfo{Table: t, Image: r.Image, Row: r.Row, Origin: r.Origin, SourceKey: r.SourceKey}) {
			return
		}
	}
}

func (l listReader) Touched(t core.TableID, fn func(core.TouchedInfo) bool) {
	for k, n := range play(t, l).hidden {
		if !fn(core.TouchedInfo{Table: t, Key: core.SourceKey(k), Count: n}) {
			return
		}
	}
}

// ── a transaction ──

func (t *listTx) Snapshot() error { t.snap = t.s.latest(); return nil }
func (t *listTx) DropSnapshot()   { t.snap = nil }

func (t *listTx) table(id core.TableID, v core.ReadView) *listTable {
	if v != core.ViewUncommitted {
		return play(id, t.snap, t.own)
	}
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	all := slices.Clone(t.s.committed)
	for o := range t.s.open {
		all = append(all, o.own...)
	}
	return play(id, all)
}

func (t *listTx) View(id core.TableID, v core.ReadView, locking bool) (core.StoredTable, error) {
	tb := t.table(id, v)
	since := slices.ContainsFunc(t.s.latest()[len(t.snap):], func(w *core.Write) bool { return w.Table == id })
	if locking && v != core.ViewUncommitted && since {
		// Rows committed since, unless the merge finds them by their Source row.
		for _, r := range play(id, t.s.latest()).rows {
			_, known := tb.rows[string(r.Image)]
			if _, hidden := tb.hidden[string(r.SourceKey)]; !known && (r.SourceKey == nil || hidden) {
				tb.extra = append(tb.extra, r)
			}
		}
	}
	return tb, nil
}

func (t *listTx) newest(id core.TableID) *listTable { return play(id, t.s.latest(), t.own) }

func (t *listTx) Newest(id core.TableID, img core.KeyImage) (*core.StoredRow, error) {
	return t.newest(id).rows[string(img)], nil
}

func (t *listTx) NewestFor(id core.TableID, key core.SourceKey) (bool, *core.StoredRow, error) {
	if _, hidden := t.newest(id).hidden[string(key)]; !hidden {
		return false, nil, nil
	}
	for _, r := range play(id, t.s.latest()).rows {
		if r.SourceKey != nil && bytes.Equal(r.SourceKey, key) {
			return true, r, nil
		}
	}
	return true, nil, nil
}

func (t *listTx) Write(w *core.Write) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.own = append(t.own, w)
	return nil
}

func (t *listTx) Undo(n int) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.own = slices.Clone(t.own[:n])
	return nil
}

func (t *listTx) Publish(seq uint64) error { return t.s.Restore(t.own, seq) }

func (t *listTx) End() {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	delete(t.s.open, t)
}

func (t *listTx) Probe(id core.TableID, v core.ReadView) (core.WriteProbe, error) {
	return listProbe{t.table(id, v), t.newest(id)}, nil
}

type listProbe struct{ view, newest *listTable }

func (p listProbe) Detached() bool { return p.view.detached }

func (p listProbe) Taken(self core.KeyImage, keys []core.UniqueKey) ([]bool, error) {
	out := make([]bool, len(keys))
	for i, k := range keys {
		for _, tb := range []*listTable{p.view, p.newest} {
			for _, r := range tb.rows {
				img := r.Image
				if !k.Identity {
					img = r.Images[k.Index]
				}
				if bytes.Equal(img, k.Image) && !bytes.Equal(r.Image, self) {
					out[i] = true
				}
			}
		}
	}
	return out, nil
}

func (p listProbe) Gone(keys []core.SourceKey) ([]bool, error) {
	out := make([]bool, len(keys))
	for i, k := range keys {
		_, a := p.view.hidden[string(k)]
		_, b := p.newest.hidden[string(k)]
		out[i] = a || b
	}
	return out, nil
}

func (p listProbe) Row(img core.KeyImage) (*core.StoredRow, error) {
	if r := p.newest.rows[string(img)]; r != nil {
		return r, nil
	}
	return p.view.rows[string(img)], nil
}

// ── a table ──

type listTable struct {
	rows     map[string]*core.StoredRow
	hidden   map[string]uint32
	images   map[string]core.KeyImage // of hidden keys
	extra    []*core.StoredRow        // a locking read's newer rows
	detached bool
}

func play(id core.TableID, lists ...[]*core.Write) *listTable {
	t := &listTable{}
	reset := func() {
		t.rows, t.hidden, t.images = map[string]*core.StoredRow{}, map[string]uint32{}, map[string]core.KeyImage{}
	}
	reset()
	hide := func(w *core.Write, n int32) {
		k := string(w.Old.SourceKey)
		if _, ok := t.hidden[k]; !ok || w.Keyless {
			t.hidden[k] += uint32(n)
		}
		if len(w.Old.PK.Image) > 0 {
			t.images[k] = w.Old.PK.Image
		}
	}
	for _, w := range slices.Concat(lists...) {
		if w.Table != id {
			continue
		}
		switch w.Kind {
		case core.WritePut, core.WriteRemove:
			if w.Old != nil && w.Old.Origin == core.OriginSource {
				hide(w, 1)
			} else if w.Old != nil {
				delete(t.rows, string(w.Old.PK.Image))
			}
			if w.Row != nil {
				t.rows[string(w.Row.Image)] = w.Row
			}
		case core.WriteHide:
			hide(w, w.Count)
		case core.WriteTruncate:
			reset()
			t.detached = true
		case core.WriteCreateTable, core.WriteDropTable:
			reset()
			t.detached = false
		case core.WriteReplaceAll:
			clear(t.rows)
			for _, r := range w.Rows {
				t.rows[string(r.Image)] = r
			}
		}
	}
	return t
}

func (t *listTable) Detached() bool          { return t.detached }
func (t *listTable) Size() (int, int, error) { return len(t.rows), len(t.hidden) + len(t.held()), nil }

// held returns the identity image of each row holding a Source key no write hid.
func (t *listTable) held() map[string]core.KeyImage {
	out := map[string]core.KeyImage{}
	for _, r := range t.rows {
		if _, ok := t.hidden[string(r.HeldKey)]; r.HeldKey != nil && !ok {
			out[string(r.HeldKey)] = r.Image
		}
	}
	return out
}

func (t *listTable) Hidden(keys []core.SourceKey, images []core.KeyImage) ([]core.Verdict, error) {
	out := make([]core.Verdict, len(keys))
	held := t.held()
	for i, k := range keys {
		out[i].Count, out[i].Touched = t.hidden[string(k)]
		if img, ok := held[string(k)]; ok {
			out[i].Held, out[i].By = true, img
		} else if i < len(images) && images[i] != nil {
			out[i].Held = t.rows[string(images[i])] != nil
		}
	}
	return out, nil
}

func (t *listTable) Find(keys []core.Key) ([]core.Found, error) {
	out := make([]core.Found, len(keys))
	for i := range keys {
		img := keys[i].Image
		out[i].Row = t.rows[string(img)]
		for _, h := range t.images {
			out[i].Hidden = out[i].Hidden || (out[i].Row == nil && bytes.Equal(h, img))
		}
		for _, r := range t.extra {
			if out[i].Row == nil && !out[i].Hidden && bytes.Equal(r.Image, img) {
				out[i].Row = r
			}
		}
	}
	return out, nil
}

func (t *listTable) HiddenKeys() (out []core.TouchedInfo, _ error) {
	for k, n := range t.hidden {
		out = append(out, core.TouchedInfo{Key: core.SourceKey(k), Count: n})
	}
	for k := range t.held() {
		out = append(out, core.TouchedInfo{Key: core.SourceKey(k), Count: 1})
	}
	return out, nil
}

func (t *listTable) ShadowImages() (out []core.KeyImage, _ error) {
	for _, img := range t.images {
		out = append(out, img)
	}
	for _, r := range t.rows {
		out = append(out, r.Image)
	}
	return out, nil
}

// sorted returns every row in the order of index ix, or of identity image.
func (t *listTable) sorted(ix int) []*core.StoredRow {
	out := slices.Clone(t.extra)
	for _, r := range t.rows {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *core.StoredRow) int {
		if ix >= 0 {
			if c := bytes.Compare(a.Images[ix], b.Images[ix]); c != 0 {
				return c
			}
		}
		return bytes.Compare(a.Image, b.Image)
	})
	return out
}

func (t *listTable) iter(ix int, rg core.ImageRange, dir core.Direction) (core.RowIter, error) {
	it := &listIter{}
	for _, r := range t.sorted(ix) {
		img := r.Image
		if ix >= 0 {
			img = r.Images[ix]
		}
		if img != nil && rg.Contains(img) {
			it.rows = append(it.rows, r)
		}
	}
	if dir == core.Backward {
		slices.Reverse(it.rows)
	}
	return it, nil
}

func (t *listTable) ByIdentity(r core.ImageRange, dir core.Direction) (core.RowIter, error) {
	return t.iter(-1, r, dir)
}

func (t *listTable) ByIndex(id core.IndexID, r core.ImageRange, dir core.Direction) (core.RowIter, error) {
	return t.iter(int(id), r, dir)
}

type listIter struct{ rows []*core.StoredRow }

func (i *listIter) Next() (*core.StoredRow, error) {
	if len(i.rows) == 0 {
		return nil, nil
	}
	r := i.rows[0]
	i.rows = i.rows[1:]
	return r, nil
}
func (i *listIter) Close() {}

// Only the composition root may know which Storage the core uses.
func TestOnlyTheAppImportsTheStorage(t *testing.T) {
	err := filepath.WalkDir("..", func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		if path == filepath.Join("..", "app.go") || strings.Contains(path, filepath.Join("internal", "delta")) {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, im := range f.Imports {
			if strings.HasSuffix(im.Path.Value, `/internal/delta"`) {
				t.Errorf("%s imports internal/delta", path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// writeSession opens a session on a local table s.l with a primary key and
// records every committed change set.
func writeSession(t *testing.T) (core.Session, core.TableID, *[]*core.ChangeSet) {
	t.Helper()
	app := core.New(core.Config{})
	app.UseDriver(&sourceServer{src: &fakeSource{tables: map[core.TableID]*fakeTable{}}})
	var sets []*core.ChangeSet
	app.Attach("vdb.transaction.commit.apply", 5, func(c, p any) (any, any, error) {
		var seen struct{ Change *core.ChangeSet }
		b, err := json.Marshal(p) // as a plug-in sees it
		if err == nil {
			err = json.Unmarshal(b, &seen)
		}
		sets = append(sets, seen.Change)
		return c, p, err
	})
	api := app.DriverAPI()
	def := core.TableDef{Namespace: []string{"s"}, Name: "l", Kind: core.Local,
		Columns: []core.ColumnDef{{Name: "id"}, {Name: "e1"}, {Name: "e2"}},
		Indexes: []core.IndexDef{{Name: "PRIMARY", Primary: true, Unique: true, Columns: []uint16{0}, OrderProven: true, EqualityProven: true}}}
	if err := api.Catalog().Load([]core.TableDef{def}, nil); err != nil {
		t.Fatal(err)
	}
	d, _ := api.Catalog().TableByName([]string{"s"}, "l")
	s, err := api.OpenSession(core.SessionInfo{ConnID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.StmtBegin(core.StmtContext{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Insert(d.ID, []core.Row{arow(1, 1, 1)}, [][]core.KeyImage{aimg(1, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	return s, d.ID, &sets
}

// A savepoint can be newer than what a statement rollback left.
func TestRollbackToASavepointPastTheStatementRollback(t *testing.T) {
	s, tb, _ := writeSession(t)
	if err := s.Savepoint("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.StmtRollback(); err != nil {
		t.Fatal(err)
	}
	if err := s.RollbackTo("a"); err != nil {
		t.Fatal(err)
	}
	if n, _, err := s.Count(tb); n != 0 || err != nil {
		t.Fatalf("count = %d, %v", n, err)
	}
}

// Plug-ins see one removal of a row, also when a later update names it again.
func TestChangeSetNamesARemovalOnce(t *testing.T) {
	s, tb, sets := writeSession(t)
	old := core.RowRef{Origin: core.OriginDelta, PK: core.Key{Image: img(1)}}
	if err := s.Delete(tb, old); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(tb, old, arow(2, 2, 2), aimg(2, 2, 2)); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, r := range (*sets)[0].Rows {
		if r.Op == core.RowDelete {
			n++
		}
	}
	if len(*sets) != 1 || n != 1 {
		t.Fatalf("%d change sets, %d removals", len(*sets), n)
	}
}
