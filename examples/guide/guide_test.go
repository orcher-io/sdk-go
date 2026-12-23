package guide

import (
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/orchertest"
)

func TestConfirmOrder(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(SendConfirmation).Returns("sent")

	receipt, err := env.ExecuteWorkflow(ConfirmOrder, Order{ID: "order-1"})
	if err != nil || receipt != "sent" {
		t.Errorf("got %q, %v", receipt, err)
	}
}

func TestApprovalExpires(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	start := env.CurrentTime()
	if got, err := env.ExecuteWorkflow(Approval, "42"); got != "42 expired" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if took := env.CurrentTime().Sub(start); took != 72*time.Hour {
		t.Errorf("it took %v", took)
	}
	handle, err := env.StartWorkflow(Approval, "43", orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := handle.SendEvent("approved", true); err != nil {
		t.Fatal(err)
	}
	if got, err := handle.Result(); got != "43 approved" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
}

func TestTheRest(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(PriceItem).ReturnsSequence(100, 250)
	env.MockTask(SendTrialEnded).Returns(true)
	if total, err := env.ExecuteWorkflow(PriceOrder, []string{"tea", "milk"}); total != 350 || err != nil {
		t.Errorf("the order costs %d, %v", total, err)
	}
	if sent, err := env.ExecuteWorkflow(Trial, "a@b.c"); !sent || err != nil {
		t.Errorf("the trial ended with %v, %v", sent, err)
	}
	if got, err := env.ExecuteWorkflow(ShipOrder, "7"); got != "7 shipped with label-7" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}

	cart := orchertest.NewTestActor(Cart, "user-42")
	for want := 1; want <= 2; want++ {
		if n, err := cart.Invoke(AddItem, "tea"); n != want || err != nil {
			t.Errorf("the cart has %d, %v", n, err)
		}
	}
	if n, err := cart.Invoke(CountItems, struct{}{}); n != 2 || err != nil {
		t.Errorf("the cart counts %d, %v", n, err)
	}
}

func TestBookTrip(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(BookHotel).Returns("hotel-ritz")
	env.MockTask(BookFlight).Returns("flight-ba-1")
	trip := Trip{Hotel: "ritz", Flight: "ba-1"}
	if got, err := env.ExecuteWorkflow(BookTrip, trip); got != "hotel-ritz and flight-ba-1" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}

	env = orchertest.NewTestWorkflowEnvironment()
	env.MockTask(BookHotel).Returns("hotel-ritz")
	env.MockTask(BookFlight).FailsWith(orcher.NewNonRetryableError("SoldOut", "no seats left"))
	env.MockTask(CancelHotel).Returns(true)
	if got, err := env.ExecuteWorkflow(BookTrip, trip); err == nil {
		t.Errorf("a trip with no flight is booked: %q", got)
	}
	if n := env.TaskCallCount(CancelHotel); n != 1 {
		t.Errorf("the hotel was cancelled %d times", n)
	}
}

// TestTheReadmeIsThisCode holds every Go block of the README to this package,
// which compiles.
func TestTheReadmeIsThisCode(t *testing.T) {
	read := func(name string) string {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for line := range strings.Lines(string(data)) {
			if line = strings.TrimSpace(line); line != "" {
				lines = append(lines, line)
			}
		}
		return strings.Join(lines, "\n")
	}
	code := read("guide.go") + "\n" + read("guide_test.go")
	blocks := regexp.MustCompile("(?s)```go\n(.*?)\n```").FindAllStringSubmatch(read("../../README.md"), -1)
	if len(blocks) < 10 {
		t.Fatalf("found %d Go blocks", len(blocks))
	}
	for _, block := range blocks {
		if !strings.Contains(code, block[1]) {
			t.Errorf("the README has code that is not in guide.go:\n%s", block[1])
		}
	}
}
