package job

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"

	cocokv1 "github.com/cocok/cocok/gen/cocok/v1"
)

var clusterGenres = []string{
	"Sci-Fi", "Aksi", "Drama", "Komedi", "Dokumenter", "Misteri", "Animasi", "Petualangan",
}

var titleAdjectives = []string{
	"Cahaya", "Bayangan", "Jejak", "Pelangi", "Cakrawala", "Gelombang", "Rahasia", "Senja", "Samudra", "Bintang",
}

var titleNouns = []string{
	"Nusantara", "Galaksi", "Waktu", "Kota", "Rimbo", "Sinyal", "Cermin", "Orbit", "Lembah", "Harmoni",
}

// GenerateSyntheticDataset deterministically builds a clustered synthetic rating dataset.
// Users belong to hidden taste clusters so recommendation quality (PRD 7.1, FR-04 >=70% cluster match)
// can be objectively measured.
func GenerateSyntheticDataset(seed int64, numUsers, numItems, numClusters int) []Rating {
	if numUsers <= 0 {
		numUsers = 200
	}
	if numItems <= 0 {
		numItems = 100
	}
	if numClusters <= 0 {
		numClusters = 5
	}
	if numClusters > numItems {
		numClusters = numItems
	}
	rng := rand.New(rand.NewSource(seed))

	// Group items by cluster deterministically
	clusterItems := make([][]int, numClusters)
	itemMeta := make([]struct {
		id       string
		title    string
		category string
		cluster  int
	}, numItems)

	for i := 0; i < numItems; i++ {
		c := i % numClusters
		clusterItems[c] = append(clusterItems[c], i)
		genre := clusterGenres[c%len(clusterGenres)]
		adj := titleAdjectives[(i+c)%len(titleAdjectives)]
		noun := titleNouns[(i/len(titleAdjectives)+c)%len(titleNouns)]
		itemMeta[i] = struct {
			id       string
			title    string
			category string
			cluster  int
		}{
			id:       fmt.Sprintf("item-%05d", i+1),
			title:    fmt.Sprintf("%s %s #%d", adj, noun, i+1),
			category: genre,
			cluster:  c,
		}
	}

	// Each user rates up to half of their cluster's items (capped at 16) with high ratings (4-5),
	// plus ~10-15% out-of-cluster items with low ratings (1-2), leaving unrated in-cluster items
	// available for top-10 recommendations.
	perCluster := numItems / numClusters
	ratingsPerUser := 12
	if perCluster/2 > 4 && perCluster/2 < ratingsPerUser {
		ratingsPerUser = perCluster / 2
	}
	if numItems < ratingsPerUser {
		ratingsPerUser = numItems
	}
	ratings := make([]Rating, 0, numUsers*ratingsPerUser)

	for u := 0; u < numUsers; u++ {
		userID := fmt.Sprintf("user-%05d", u+1)
		uCluster := u % numClusters
		ownItems := clusterItems[uCluster]

		seen := make(map[int]bool, ratingsPerUser)
		inClusterTarget := (ratingsPerUser * 90) / 100
		if inClusterTarget > len(ownItems)-1 && len(ownItems) > 1 {
			inClusterTarget = len(ownItems) - 1
		}

		// Sample in-cluster items
		for count := 0; count < inClusterTarget; {
			idx := ownItems[rng.Intn(len(ownItems))]
			if seen[idx] {
				continue
			}
			seen[idx] = true
			count++
			score := float64(4 + rng.Intn(2)) // 4 or 5
			m := itemMeta[idx]
			ratings = append(ratings, Rating{
				UserID:   userID,
				ItemID:   m.id,
				Rating:   score,
				Title:    m.title,
				Category: m.category,
			})
		}

		// Sample out-of-cluster items
		for len(seen) < ratingsPerUser {
			idx := rng.Intn(numItems)
			if seen[idx] {
				continue
			}
			seen[idx] = true
			score := float64(1 + rng.Intn(2)) // 1 or 2
			if itemMeta[idx].cluster == uCluster {
				score = float64(4 + rng.Intn(2))
			}
			m := itemMeta[idx]
			ratings = append(ratings, Rating{
				UserID:   userID,
				ItemID:   m.id,
				Rating:   score,
				Title:    m.title,
				Category: m.category,
			})
		}
	}
	return ratings
}

// UserClusterForSynthetic returns the ground-truth taste cluster category for a synthetic user ID.
func UserClusterForSynthetic(userID string, numClusters int) (string, bool) {
	if !strings.HasPrefix(userID, "user-") || numClusters <= 0 {
		return "", false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(userID, "user-"))
	if err != nil || n <= 0 {
		return "", false
	}
	c := (n - 1) % numClusters
	return clusterGenres[c%len(clusterGenres)], true
}

// LoadRatingsFromFile reads MovieLens (`::` separated) or CSV (`user,item,rating`) ratings.
func LoadRatingsFromFile(path string) ([]Rating, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var ratings []Rating
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(strings.ToLower(line), "user") {
			continue
		}
		var parts []string
		if strings.Contains(line, "::") {
			parts = strings.Split(line, "::")
		} else {
			parts = strings.Split(line, ",")
		}
		if len(parts) < 3 {
			continue
		}
		score, err := strconv.ParseFloat(strings.TrimSpace(parts[2]), 64)
		if err != nil {
			continue
		}
		uid := strings.TrimSpace(parts[0])
		iid := strings.TrimSpace(parts[1])
		ratings = append(ratings, Rating{
			UserID:   uid,
			ItemID:   iid,
			Rating:   score,
			Title:    "Item " + iid,
			Category: "Catalog",
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return ratings, nil
}

// ResolveDataset resolves input ratings based on TrainParams.
func ResolveDataset(params *cocokv1.TrainParams) ([]Rating, error) {
	if params == nil {
		return GenerateSyntheticDataset(42, 200, 100, 5), nil
	}
	switch strings.ToLower(strings.TrimSpace(params.GetSource())) {
	case "", "synthetic":
		seed := params.GetSeed()
		if seed == 0 {
			seed = 42
		}
		users := int(params.GetNumUsers())
		if users <= 0 {
			users = 200
		}
		items := int(params.GetNumItems())
		if items <= 0 {
			items = 100
		}
		clusters := int(params.GetNumClusters())
		if clusters <= 0 {
			clusters = 5
		}
		return GenerateSyntheticDataset(seed, users, items, clusters), nil
	case "inline":
		in := params.GetInlineRatings()
		out := make([]Rating, 0, len(in))
		for _, r := range in {
			title := r.GetTitle()
			if title == "" {
				title = r.GetItemId()
			}
			cat := r.GetCategory()
			if cat == "" {
				cat = "General"
			}
			out = append(out, Rating{
				UserID:   r.GetUserId(),
				ItemID:   r.GetItemId(),
				Rating:   r.GetRating(),
				Title:    title,
				Category: cat,
			})
		}
		return out, nil
	case "movielens", "file":
		if params.GetDatasetPath() == "" {
			return nil, fmt.Errorf("dataset_path is required for source=%s", params.GetSource())
		}
		return LoadRatingsFromFile(params.GetDatasetPath())
	default:
		return nil, fmt.Errorf("unsupported dataset source %q", params.GetSource())
	}
}
