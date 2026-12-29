package v2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Azure/azure-kusto-go/azkustodata/query"
	"github.com/stretchr/testify/require"
)

const terminalHeader = `[{"FrameType":"DataSetHeader","IsProgressive":false,"Version":"v2.0","IsFragmented":true,"ErrorReportingPlacement":"EndOfTable"}
,{"FrameType":"DataTable","TableId":0,"TableKind":"QueryProperties","TableName":"@ExtendedProperties","Columns":[],"Rows":[]}
`

const terminalTable = `,{"FrameType":"TableHeader","TableId":1,"TableKind":"PrimaryResult","TableName":"PrimaryResult","Columns":[{"ColumnName":"a","ColumnType":"int"}]}
,{"FrameType":"TableFragment","TableId":1,"Rows":[[1],[2],[3]]}
`

// A regression here only shows on some runs, so each case is repeated.
const terminalAttempts = 200

// drainRows reads the table to the end and returns the last error it reported.
func drainRows(table query.IterativeTable) error {
	var err error
	for row := range table.Rows() {
		if row.Err() != nil {
			err = row.Err()
		}
	}
	return err
}

func TestIterativeTableReportsReadError(t *testing.T) {
	readErr := errors.New("connection lost")
	for _, capacity := range []struct{ rows, tables int }{{0, 1}, {1, 0}, {1, 1}, {10, 1}} {
		t.Run(fmt.Sprintf("rows=%d,tables=%d", capacity.rows, capacity.tables), func(t *testing.T) {
			for i := 0; i < terminalAttempts; i++ {
				reader := io.MultiReader(strings.NewReader(terminalHeader+terminalTable), iotest.ErrReader(readErr))
				dataset, err := NewIterativeDataset(context.Background(), io.NopCloser(reader), 1, capacity.rows, capacity.tables)
				require.NoError(t, err)

				result := <-dataset.Tables()
				require.NoError(t, result.Err())
				table, err := result.Table().ToTable()
				require.ErrorIs(t, err, readErr, "attempt %d returned a truncated table as complete: %v", i, table)
				require.NoError(t, dataset.Close())
			}
		})
	}
}

// A consumer that skips the rows must still see the end of the tables when the row buffer is full.
func TestTablesEndAfterReadErrorWithUnreadRows(t *testing.T) {
	readErr := errors.New("connection lost")
	reader := io.MultiReader(strings.NewReader(terminalHeader+terminalTable), iotest.ErrReader(readErr))
	dataset, err := NewIterativeDataset(context.Background(), io.NopCloser(reader), 1, 3, 1)
	require.NoError(t, err)
	defer dataset.Close()

	var table query.IterativeTable
	var tablesErr error
	timeout := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case result, ok := <-dataset.Tables():
			if !ok {
				open = false
			} else if result.Err() != nil {
				tablesErr = result.Err()
			} else {
				table = result.Table()
			}
		case <-timeout:
			t.Fatal("Tables() was not closed")
		}
	}
	require.ErrorIs(t, tablesErr, readErr)
	require.ErrorIs(t, drainRows(table), readErr)
}

func TestIterativeTableReportsCancellation(t *testing.T) {
	for _, rowCapacity := range []int{0, 1, 2, 10} {
		t.Run(fmt.Sprintf("rowCapacity=%d", rowCapacity), func(t *testing.T) {
			for i := 0; i < terminalAttempts; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				pr, pw := io.Pipe()
				go func() { _, _ = io.WriteString(pw, terminalHeader+terminalTable) }()
				dataset, err := NewIterativeDataset(ctx, pr, 1, rowCapacity, 1)
				require.NoError(t, err)

				result := <-dataset.Tables()
				require.NoError(t, result.Err())
				first := <-result.Table().Rows()
				require.NoError(t, first.Err())

				cancel()
				require.NoError(t, pw.CloseWithError(context.Canceled))
				// Give the dataset time to finish while nothing is reading, so that the row buffer can be full.
				if i == 0 {
					time.Sleep(10 * time.Millisecond)
				}

				// Rows may be lost to the cancellation, but the table must end with an error.
				last, failed := int32(1), false
				for row := range result.Table().Rows() {
					if row.Err() != nil {
						failed = true
						continue
					}
					value, err := row.Row().IntByIndex(0)
					require.NoError(t, err)
					require.Greater(t, *value, last, "attempt %d repeated or reordered a row", i)
					last = *value
				}
				require.True(t, failed, "attempt %d ended the table without an error", i)
				require.NoError(t, dataset.Close())
			}
		})
	}
}

// The whole response is readable here, so nothing but the cancellation itself can fail the stream.
func TestIterativeTableReportsCancellationOfBufferedResponse(t *testing.T) {
	const response = terminalHeader + terminalTable + `,{"FrameType":"TableCompletion","TableId":1,"RowCount":3}
,{"FrameType":"DataSetCompletion","HasErrors":false,"Cancelled":false}
]
`
	for i := 0; i < terminalAttempts; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		dataset, err := NewIterativeDataset(ctx, io.NopCloser(strings.NewReader(response)), 1, 1, 1)
		require.NoError(t, err)

		result := <-dataset.Tables()
		require.NoError(t, result.Err())
		// Let the parser block on the second row, so that cancelling makes it drop rows.
		time.Sleep(time.Millisecond)
		cancel()
		time.Sleep(time.Millisecond)

		rows, failed := 0, false
		for row := range result.Table().Rows() {
			if row.Err() != nil {
				failed = true
			} else {
				rows++
			}
		}
		require.True(t, failed || rows == 3, "attempt %d ended the table after %d of 3 rows without an error", i, rows)
		require.NoError(t, dataset.Close())
	}
}

func TestToDatasetReportsCancellationBetweenTables(t *testing.T) {
	for i := 0; i < terminalAttempts; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		pr, pw := io.Pipe()
		written := make(chan struct{})
		go func() {
			_, _ = io.WriteString(pw, terminalHeader)
			close(written)
		}()
		dataset, err := NewIterativeDataset(ctx, pr, 1, 1, 1)
		require.NoError(t, err)

		<-written
		cancel()
		require.NoError(t, pw.CloseWithError(context.Canceled))

		ds, err := dataset.ToDataset()
		require.Error(t, err, "attempt %d returned an incomplete dataset as complete: %v", i, ds)
	}
}
