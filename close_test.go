package dsqueue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ipfs/go-datastore"
	"github.com/ipfs/go-dsqueue"
)

type failingPutDS struct {
	datastore.Batching
	putErr error
}

func (f *failingPutDS) Put(ctx context.Context, key datastore.Key, value []byte) error {
	return f.putErr
}

func TestCloseReturnsFlushError(t *testing.T) {
	ds := &failingPutDS{
		Batching: datastore.NewMapDatastore(),
		putErr:   errors.New("disk full"),
	}
	q := dsqueue.New(ds, "flush-err")
	if err := q.Put([]byte("item-1")); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err == nil {
		t.Fatal("expected Close to return flush error when datastore Put fails, got nil")
	}
}
