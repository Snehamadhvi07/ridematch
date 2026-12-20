// Command demo talks to a running RideMatch server over gRPC and walks
// through the main scenarios: matching, idempotent retries, the trip state
// machine, and many riders competing for a few drivers.
//
//	go run ./cmd/demo -addr localhost:50051
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/Snehamadhvi07/ridematch/gen/ridematch/v1"
)

// MG Road, Bengaluru.
const pickupLat, pickupLng = 12.9756, 77.6066

func east(km float64) *pb.Location { return &pb.Location{Lat: pickupLat, Lng: pickupLng + km/108.4} }

func main() {
	addr := flag.String("addr", "localhost:50051", "RideMatch server address")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewRideMatchClient(conn)
	ctx := context.Background()
	run := time.Now().Format("150405") // keeps IDs unique across demo runs

	id := func(prefix string, n int) string { return fmt.Sprintf("%s-%s-%d", prefix, run, n) }
	online := func(driver string, loc *pb.Location) {
		must(c.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{DriverId: driver, Location: loc}))
		must(c.SetDriverAvailability(ctx, &pb.SetDriverAvailabilityRequest{DriverId: driver, Online: true}))
	}

	fmt.Println("== 1. Match the nearest driver")
	for i, km := range []float64{2.5, 0.4, 1.2} {
		online(id("driver", i), east(km))
		fmt.Printf("   %s online, %.1f km from pickup\n", id("driver", i), km)
	}
	rider := id("rider", 0)
	trip := must(c.RequestTrip(ctx, &pb.RequestTripRequest{RiderId: rider, Pickup: east(0), IdempotencyKey: "tap-1"}))
	fmt.Printf("   %s requested -> matched %s (%.2f km away), trip %s\n", rider, trip.DriverId, trip.DriverDistanceKm, trip.Id[:8])

	fmt.Println("\n== 2. Retry with the same idempotency key (e.g. network timeout)")
	retry := must(c.RequestTrip(ctx, &pb.RequestTripRequest{RiderId: rider, Pickup: east(0), IdempotencyKey: "tap-1"}))
	fmt.Printf("   retry returned trip %s, same trip: %v\n", retry.Id[:8], retry.Id == trip.Id)

	fmt.Println("\n== 3. Trip state machine")
	_, err = c.AcceptTrip(ctx, &pb.DriverTripRequest{TripId: trip.Id, DriverId: id("driver", 0)})
	fmt.Printf("   wrong driver accepts       -> %v\n", status.Code(err))
	_, err = c.CompleteTrip(ctx, &pb.DriverTripRequest{TripId: trip.Id, DriverId: trip.DriverId})
	fmt.Printf("   complete before starting   -> %v\n", status.Code(err))
	ref := &pb.DriverTripRequest{TripId: trip.Id, DriverId: trip.DriverId}
	fmt.Printf("   accept                     -> %v\n", must(c.AcceptTrip(ctx, ref)).Status)
	fmt.Printf("   start                      -> %v\n", must(c.StartTrip(ctx, ref)).Status)
	fmt.Printf("   complete                   -> %v\n", must(c.CompleteTrip(ctx, ref)).Status)

	fmt.Println("\n== 4. 30 riders request at once, 8 drivers free (5 new + the 3 from step 1)")
	for i := 10; i < 15; i++ {
		online(id("driver", i), east(float64(i-9)*0.3))
	}
	var mu sync.Mutex
	got := map[string]bool{}
	var matched, none int
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr, err := c.RequestTrip(ctx, &pb.RequestTripRequest{RiderId: id("burst", i), Pickup: east(0), IdempotencyKey: "tap"})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				matched++
				if got[tr.DriverId] {
					fmt.Printf("   BUG: %s matched twice\n", tr.DriverId)
				}
				got[tr.DriverId] = true
			case status.Code(err) == codes.ResourceExhausted:
				none++
			default:
				fmt.Println("   error:", err)
			}
		}()
	}
	wg.Wait()
	fmt.Printf("   %d matched to %d distinct drivers, %d told no driver available (%v)\n",
		matched, len(got), none, time.Since(start).Round(time.Millisecond))
}

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}
