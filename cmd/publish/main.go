// Command publish puts one sample form submission on the Cloudflare queue,
// shaped like what a site Worker sends. It is for testing a Cloudflare
// setup end to end without a live site.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/CdreKaputt/earendil/internal/cfqueue"
	"github.com/CdreKaputt/earendil/internal/devqueue"
)

func main() {
	siteID := flag.String("site", "dev-site", "site ID to put in the submission")
	flag.Parse()

	if err := run(*siteID); err != nil {
		fmt.Fprintf(os.Stderr, "publish: %v\n", err)
		os.Exit(1)
	}
}

func run(siteID string) error {
	var missing []error
	get := func(name string) string {
		v := os.Getenv(name)
		if v == "" {
			missing = append(missing, fmt.Errorf("%s is required", name))
		}
		return v
	}
	accountID, queueID, token := get("CF_ACCOUNT_ID"), get("CF_QUEUE_ID"), get("CF_API_TOKEN")
	if err := errors.Join(missing...); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	body := devqueue.SampleBody(siteID)
	if err := cfqueue.New(accountID, queueID, token).Push(ctx, body); err != nil {
		return err
	}
	fmt.Printf("published: %s\n", body)
	return nil
}
