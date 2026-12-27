package docker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// Events wakes the caller on connection and each event. The caller owns reconnects and rescans.
func (e *Engine) Events(ctx context.Context, label string, wake func()) error {
	query, err := filters(label, true)
	if err != nil {
		return err
	}
	res, err := e.do(ctx, http.MethodGet, apiPrefix+"/events?filters="+query, nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return responseError(res.StatusCode)
	}
	wake()
	stream := bufio.NewScanner(res.Body)
	for stream.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !json.Valid(stream.Bytes()) {
			return errors.New("invalid docker event")
		}
		wake()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := stream.Err(); err != nil {
		return err
	}
	return io.EOF
}
