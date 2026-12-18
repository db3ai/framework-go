package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/db"
)

type lifecycleAuthor struct {
	ID, Owner, Name string
}

type lifecycleCounts struct {
	Live, Trashed, Total int64
}

type lifecycleFixture struct {
	Version       int
	Author, Other lifecycleAuthor
	Posts         []struct {
		ID, Title string
		Author    *string
	}
	PrivateValue, PendingName, PatchName string
	Counts                               map[string]lifecycleCounts
}

// TestSharedRecordLifecycle runs the shared relation and trash contract against real foreign keys.
func TestSharedRecordLifecycle(t *testing.T) {
	shared := os.Getenv("DB3_CONTRACTS_DIR")
	if shared == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared record lifecycle")
	}
	var fixture lifecycleFixture
	raw, err := os.ReadFile(filepath.Join(shared, "fixtures", "record-lifecycle-v1.json"))
	requireRecordSuccess(t, err)
	requireRecordSuccess(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 1 || len(fixture.Posts) != 3 {
		t.Fatal("unsupported record lifecycle fixture")
	}
	pool := recordPool(t)
	authors, posts := lifecycleModels(t, pool)
	ctx := t.Context()
	author := saveLifecycleAuthor(t, authors, pool, fixture.Author, fixture.PrivateValue)
	saveLifecycleAuthor(t, authors, pool, fixture.Other, fixture.PrivateValue)
	for index, input := range fixture.Posts {
		var target any
		if index == 0 {
			target = author
		} else if input.Author != nil {
			target = *input.Author
		}
		saveLifecyclePost(t, posts, pool, input.ID, input.Title, target)
	}
	firstPost := posts.Query(pool).Where("id", fixture.Posts[0].ID)
	verifyLinkDisplay(t, fixture, firstPost, posts.Query(pool))
	verifyQueryWindow(t, fixture, posts.Query(pool))
	verifyRelationTransaction(t, authors, posts, pool, fixture)

	checkLifecycleCounts(t, authors.Query(pool), fixture.Counts["initial"])
	owned := authors.Query(pool).Where("owner", fixture.Author.Owner)
	count, err := owned.WhereIn("authorId", fixture.Author.ID, fixture.Other.ID).Count(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = owned.WhereIn("authorId").Count(ctx)
	checkWriteCount(t, count, err, 0)
	stale, err := owned.Where("authorId", fixture.Author.ID).First(ctx)
	requireRecordSuccess(t, err)
	requireRecordSuccess(t, author.Set("name", fixture.PendingName))
	requireRecordSuccess(t, author.Delete(ctx))
	trashed, err := author.Trashed()
	requireRecordSuccess(t, err)
	if !trashed || requiredDisplay(t, author, "deletedAt") != requiredDisplay(t, author, "updatedAt") {
		t.Fatal("deleting should set both lifecycle timestamps")
	}
	requireRecordSuccess(t, stale.Set("name", "Stale edit"))
	if err := stale.Save(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a live query mutated a concurrently trashed row: %v", err)
	}
	deleted, err := owned.OnlyTrashed().Select("name").First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, deleted, "name", fixture.Author.Name)
	deletedMarker, err := deleted.Trashed()
	requireRecordSuccess(t, err)
	if !deletedMarker {
		t.Fatal("projected trashed row lost its lifecycle state")
	}
	missing, err := firstPost.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, missing, "author", fixture.Author.ID)
	requireRecordSuccess(t, missing.Include(ctx, "author"))
	assertRecordValue(t, missing, "author", nil)
	checkLifecycleCounts(t, authors.Query(pool), fixture.Counts["deleted"])
	verifyTrashedOwnerScope(t, pool, authors, deleted, fixture)
	verifyTransactionalPatch(t, pool, authors, fixture)

	requireRecordSuccess(t, author.Restore(ctx))
	trashed, err = author.Trashed()
	requireRecordSuccess(t, err)
	if trashed {
		t.Fatal("restore left the deletion marker set")
	}
	restored, err := owned.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, restored, "name", fixture.Author.Name)
	requireRecordSuccess(t, author.Save(ctx))
	restored, err = owned.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, restored, "name", fixture.PendingName)
	checkLifecycleCounts(t, authors.Query(pool), fixture.Counts["restored"])

	count, err = owned.Delete(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = authors.Query(pool).Where("owner", fixture.Other.Owner).Restore(ctx)
	checkWriteCount(t, count, err, 0)
	count, err = owned.Restore(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = owned.OnlyTrashed().ForceDelete(ctx)
	checkWriteCount(t, count, err, 0)
	count, err = owned.Delete(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = owned.OnlyTrashed().ForceDelete(ctx)
	checkWriteCount(t, count, err, 1)
	checkLifecycleCounts(t, authors.Query(pool), fixture.Counts["purged"])
	purged, err := firstPost.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, purged, "author", nil)
}

// verifyQueryWindow checks logical predicates and a count independent of an ordered page.
func verifyQueryWindow(t *testing.T, fixture lifecycleFixture, posts db.Query) {
	t.Helper()
	ctx := t.Context()
	first, second, last := fixture.Posts[0], fixture.Posts[1], fixture.Posts[2]
	count, err := posts.WhereNull("author").Count(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = posts.WhereNotNull("author").Count(ctx)
	checkWriteCount(t, count, err, 2)
	count, err = posts.WhereBetween("id", first.ID, second.ID).Count(ctx)
	checkWriteCount(t, count, err, 2)
	count, err = posts.WhereCompare("title", db.Like, "Second%").Count(ctx)
	checkWriteCount(t, count, err, 1)
	count, err = posts.WhereCompare("title", db.NotLike, "Second%").Count(ctx)
	checkWriteCount(t, count, err, 2)
	tail, err := posts.WhereCompare("id", db.GreaterThan, first.ID).OrderBy("id", false).Offset(1).Select("title").All(ctx)
	requireRecordSuccess(t, err)
	if len(tail) != 1 {
		t.Fatalf("expected one remaining post, got %d", len(tail))
	}
	assertRecordValue(t, tail[0], "title", last.Title)
	page := posts.OrderBy("id", false).Offset(2).Limit(1).Select("title")
	count, err = page.Count(ctx)
	checkWriteCount(t, count, err, 3)
	count, err = page.CountField(ctx, "author")
	checkWriteCount(t, count, err, 2)
	post, err := page.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, post, "title", last.Title)
}

// verifyTransactionalPatch checks the patch visibility scope and the caller's rollback.
func verifyTransactionalPatch(t *testing.T, pool *sql.DB, authors *db.Model, fixture lifecycleFixture) {
	t.Helper()
	ctx := t.Context()
	changes := map[string]any{"name": fixture.PatchName}
	owned := authors.Query(pool).Where("owner", fixture.Author.Owner)
	count, err := owned.Patch(ctx, changes)
	checkWriteCount(t, count, err, 0)
	// The caller rolls back this edit while preserving the earlier committed trash marker.
	tx, err := pool.BeginTx(ctx, nil)
	requireRecordSuccess(t, err)
	defer tx.Rollback()
	trashed := authors.Query(tx).Where("owner", fixture.Author.Owner).OnlyTrashed()
	count, err = trashed.Patch(ctx, changes)
	checkWriteCount(t, count, err, 1)
	changed, err := trashed.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, changed, "name", fixture.PatchName)
	requireRecordSuccess(t, tx.Rollback())
	previous, err := owned.OnlyTrashed().First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, previous, "name", fixture.Author.Name)
}

// lifecycleModels builds two models over independent tables with a real nullable foreign key.
func lifecycleModels(t *testing.T, pool *sql.DB) (*db.Model, *db.Model) {
	t.Helper()
	authorTable := createRecordTable(t, pool, "author_key CHAR(26) PRIMARY KEY, owner VARCHAR(32) NOT NULL, name VARCHAR(80) NOT NULL, private_value VARCHAR(80), deleted_at DATETIME(3), updated_at DATETIME(3)")
	postTable := createRecordTable(t, pool, "id CHAR(26) PRIMARY KEY, title VARCHAR(80) NOT NULL, author_id CHAR(26), FOREIGN KEY (author_id) REFERENCES `"+authorTable+"`(author_key) ON DELETE SET NULL")
	private := db.Text("privateValue", db.TextOptions{Column: "private_value"})
	bind := private.Bind
	private.Bind = func() db.BoundField { return &hiddenFixtureField{bind()} }
	authors, err := db.DefineModel(db.ModelOptions{
		Table: authorTable, Primary: "authorId", SoftDelete: "deletedAt",
		Fields: []db.Field{
			db.ULID("authorId", "author_key", false),
			db.Text("owner", db.TextOptions{Required: true}),
			db.Text("name", db.TextOptions{Required: true}),
			private,
			db.Timestamp("deletedAt", "deleted_at", false, db.ManualTime),
			db.Timestamp("updatedAt", "updated_at", true, db.ModificationTime),
		},
	})
	requireRecordSuccess(t, err)
	posts, err := db.DefineModel(db.ModelOptions{
		Table: postTable, Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Text("title", db.TextOptions{Required: true}),
			db.Link("author", func() *db.Model { return authors }, db.LinkOptions{}),
		},
	})
	requireRecordSuccess(t, err)
	return authors, posts
}

type hiddenFixtureField struct{ db.BoundField }

// Display keeps the synthetic private value out of both direct and expanded JSON.
func (*hiddenFixtureField) Display() (any, bool) { return nil, false }

// saveLifecycleAuthor persists an author using public record assignment.
func saveLifecycleAuthor(t *testing.T, model *db.Model, conn db.Connection, input lifecycleAuthor, private string) *db.Record {
	t.Helper()
	record, err := model.New(conn)
	requireRecordSuccess(t, err)
	requireRecordSuccess(t, record.Set("authorId", input.ID))
	requireRecordSuccess(t, record.Set("owner", input.Owner))
	requireRecordSuccess(t, record.Set("name", input.Name))
	requireRecordSuccess(t, record.Set("privateValue", private))
	requireRecordSuccess(t, record.Save(t.Context()))
	return record
}

// saveLifecyclePost persists a reference assigned as an identity, model instance or null.
func saveLifecyclePost(t *testing.T, model *db.Model, conn db.Connection, id, title string, author any) {
	t.Helper()
	record, err := model.New(conn)
	requireRecordSuccess(t, err)
	requireRecordSuccess(t, record.Set("id", id))
	requireRecordSuccess(t, record.Set("title", title))
	requireRecordSuccess(t, record.Set("author", author))
	requireRecordSuccess(t, record.Save(t.Context()))
}

// verifyLinkDisplay checks plain IDs, loaded references and safe batch projection.
func verifyLinkDisplay(t *testing.T, fixture lifecycleFixture, first, all db.Query) {
	t.Helper()
	ctx := t.Context()
	post, err := first.First(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, post, "author", fixture.Author.ID)
	ref, err := post.Reference("author")
	requireRecordSuccess(t, err)
	related, err := ref.Load(ctx)
	requireRecordSuccess(t, err)
	assertRecordValue(t, related, "authorId", fixture.Author.ID)
	assertRecordValue(t, post, "author", fixture.Author.ID)

	included, err := all.Select("title").WithRelation("author").OrderBy("id", false).All(ctx)
	requireRecordSuccess(t, err)
	if len(included) != len(fixture.Posts) {
		t.Fatal("batched relation changed the source result size")
	}
	for index, row := range included {
		assertRecordValue(t, row, "title", fixture.Posts[index].Title)
	}
	value, _ := included[0].Value("author")
	nested, ok := value.(map[string]any)
	if !ok || nested["name"] != fixture.Author.Name || nested["authorId"] != fixture.Author.ID {
		t.Fatal("batch relation did not expand the target's public fields")
	}
	if _, visible := nested["privateValue"]; visible {
		t.Fatal("expanded relation included the private value")
	}
	firstRef, err := included[0].Reference("author")
	requireRecordSuccess(t, err)
	secondRef, err := included[1].Reference("author")
	requireRecordSuccess(t, err)
	left, leftLoaded := firstRef.Loaded()
	right, rightLoaded := secondRef.Loaded()
	if !leftLoaded || !rightLoaded || left == nil || left != right {
		t.Fatal("repeated foreign keys did not share the batch result")
	}
	assertRecordValue(t, included[2], "author", nil)
}

// verifyRelationTransaction proves an included row keeps the caller's read and write connection.
func verifyRelationTransaction(t *testing.T, authors, posts *db.Model, pool *sql.DB, fixture lifecycleFixture) {
	t.Helper()
	ctx := t.Context()
	rollback := errors.New("fixture rollback")
	var related *db.Record
	var postID string
	// The linked author and its post must be visible together until both are rolled back.
	err := db.Transaction(ctx, pool, func(tx *sql.Tx) error {
		authorInput := fixture.Author
		var err error
		authorInput.ID, err = db.NewID()
		requireRecordSuccess(t, err)
		postID, err = db.NewID()
		requireRecordSuccess(t, err)
		author := saveLifecycleAuthor(t, authors, tx, authorInput, fixture.PrivateValue)
		saveLifecyclePost(t, posts, tx, postID, fixture.Posts[0].Title, author)
		loaded, err := posts.Query(tx).WithRelation("author").Where("id", postID).First(ctx)
		requireRecordSuccess(t, err)
		ref, err := loaded.Reference("author")
		requireRecordSuccess(t, err)
		related, _ = ref.Loaded()
		assertRecordValue(t, related, "authorId", authorInput.ID)
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("transaction failed to roll back: %v", err)
	}
	requireRecordSuccess(t, related.Set("name", fixture.PendingName))
	if err := related.Save(ctx); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("the included row lost transaction affinity: %v", err)
	}
	count, err := posts.Query(pool).Where("id", postID).Count(ctx)
	checkWriteCount(t, count, err, 0)
}

// verifyTrashedOwnerScope checks that a stale owner cannot restore or purge another owner's row.
func verifyTrashedOwnerScope(t *testing.T, pool *sql.DB, authors *db.Model, stale *db.Record, fixture lifecycleFixture) {
	t.Helper()
	ctx := t.Context()
	row, err := authors.Query(pool).OnlyTrashed().Where("authorId", fixture.Author.ID).First(ctx)
	requireRecordSuccess(t, err)
	requireRecordSuccess(t, row.Set("owner", fixture.Other.Owner))
	requireRecordSuccess(t, row.Save(ctx))
	if err := stale.Restore(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a stale owner restored a trashed row: %v", err)
	}
	if err := stale.ForceDelete(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a stale owner purged a trashed row: %v", err)
	}
	requireRecordSuccess(t, row.Set("owner", fixture.Author.Owner))
	requireRecordSuccess(t, row.Save(ctx))
}

// checkLifecycleCounts asserts shared expectations for all three visibility scopes.
func checkLifecycleCounts(t *testing.T, query db.Query, expected lifecycleCounts) {
	t.Helper()
	live, err := query.WithTrashed().WithoutTrashed().Count(t.Context())
	checkWriteCount(t, live, err, expected.Live)
	deleted, err := query.OnlyTrashed().Count(t.Context())
	checkWriteCount(t, deleted, err, expected.Trashed)
	total, err := query.WithTrashed().Count(t.Context())
	checkWriteCount(t, total, err, expected.Total)
}

// checkWriteCount checks an affected-row or count result after successful SQL.
func checkWriteCount(t *testing.T, actual int64, err error, expected int64) {
	t.Helper()
	requireRecordSuccess(t, err)
	if actual != expected {
		t.Fatalf("expected %d records, got %d", expected, actual)
	}
}

// requireRecordSuccess stops the fixture before reading a failed operation's result.
func requireRecordSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
