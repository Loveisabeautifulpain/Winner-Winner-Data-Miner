package tournament

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/storage"
)

// evidence is what the stored discovery documents of a run prove. Links come
// from the documents, which have a checksum; match_keys must agree with them.
type evidence struct {
	listingOK   bool
	listed      int // distinct tournaments in the listing
	tournaments int // of those, in scope: all, or the one that RunLive selected
	details     int // listed tournaments with a proven document
	linked      int // of those, with match references that match_keys agrees with
	unrelated   int // of those, without a match relationship
	disagree    int // of those, with different match_keys
	// owners maps match IDs in scope to the tournaments whose document refers to
	// them. In scope are all matches, or the first one of a sampled run.
	owners  map[string][]string
	suspect map[string]bool // match IDs in a document with different match_keys
	// lost means that a stored detail is gone or unproven. It may have referred
	// to any match, so no match is then known to have a single owner.
	lost bool
}

// readEvidence fails if a stored detail contradicts its checksum. Anything
// missing or inconsistent is reported in the result instead.
func (r *runner) readEvidence(runID string) (evidence, error) {
	ev := evidence{owners: map[string][]string{}, suspect: map[string]bool{}}
	listed := map[string]bool{}
	if raw, sidecar, err := r.store.ListingWithManifest(runID); err == nil && r.sameOrigin(sidecar.Evidence) {
		if ids, err := discovery.ParseTournaments(raw); err == nil {
			ev.listingOK = true
			for _, id := range ids {
				listed[id] = true
			}
			ev.listed, ev.tournaments = len(listed), len(listed)
		}
	}
	if r.sampled {
		ev.tournaments = 1
	}
	details, err := r.store.Details(runID)
	if err != nil {
		return evidence{}, err
	}
	for _, detail := range details {
		refs, hasMatches, err := discovery.ParseTournament(detail.Document, detail.TournamentID)
		if err != nil || r.detailDisputed || !r.sameOrigin(detail.Evidence) || ev.listingOK && !listed[detail.TournamentID] {
			ev.lost = true
			continue
		}
		ev.details++
		records := discovery.BuildRecords(r.opts.Shard, "", refs, r.clock.Now())
		agrees := sameKeys(records, detail.MatchKeys)
		switch {
		case !agrees:
			ev.disagree++
		case hasMatches:
			ev.linked++
		default:
			ev.unrelated++
		}
		if r.sampled && len(records) > 1 {
			records = records[:1]
		}
		for _, record := range records {
			ev.owners[record.MatchID] = append(ev.owners[record.MatchID], detail.TournamentID)
			if !agrees {
				ev.suspect[record.MatchID] = true
			}
		}
	}
	stored, known := r.storedDetails(runID)
	if !known {
		// Without the matrix of that run, only a full set proves that none is gone.
		stored, known = ev.tournaments, ev.listingOK
	}
	if !known || ev.details < stored {
		ev.lost = true
	}
	return ev, nil
}

// sameKeys reports whether keys names exactly the distinct matches of records.
func sameKeys(records []discovery.Record, keys []storage.MatchKey) bool {
	if len(records) != len(keys) {
		return false
	}
	want := map[storage.MatchKey]bool{}
	for _, record := range records {
		want[storage.MatchKey{Shard: record.Shard, MatchID: record.MatchID}] = true
	}
	for _, key := range keys {
		if !want[key] {
			return false
		}
		delete(want, key) // so that a repeated key is noticed
	}
	return true
}

// storedDetails is how many details a run stored according to its matrix.
func (r *runner) storedDetails(runID string) (n int, known bool) {
	if runID == r.opts.RunID {
		return r.report.Matrix.Row(StepDetail).Succeeded, true
	}
	matrix, ok := r.storedMatrix(runID)
	if !ok {
		return 0, false
	}
	row := matrix.Row(StepDetail)
	if row == nil {
		return 0, false
	}
	return row.Succeeded, true
}

// storedMatrix reads the matrix of an earlier run.
func (r *runner) storedMatrix(runID string) (matrix Matrix, ok bool) {
	raw, err := os.ReadFile(MatrixPath(r.opts.DataDir, runID))
	if err != nil || json.Unmarshal(raw, &matrix) != nil || matrix.RunID != runID {
		return Matrix{}, false
	}
	return matrix, true
}

// origin finds where the data of an earlier run came from. evidence is what its
// sidecars must say, and label is for the rows of the rerun. Without a matrix
// the snapshot alone does not prove the label. If the two contradict each
// other, or neither says anything, no sidecar can be trusted either.
func origin(stored Matrix, known bool, records []discovery.Record) (evidence, label string) {
	snapshot := ""
	if len(records) > 0 {
		switch records[0].Source {
		case discovery.SourceTournamentLive:
			snapshot = EvidenceLive
		case discovery.SourceTournamentMock:
			snapshot = EvidenceMock
		}
	}
	if !known {
		if snapshot == "" {
			snapshot = EvidenceUnverified
		}
		return snapshot, EvidenceUnverified
	}
	row := stored.Row(StepListing)
	if row == nil || row.Evidence != EvidenceLive && row.Evidence != EvidenceMock || snapshot != "" && snapshot != row.Evidence {
		return EvidenceUnverified, EvidenceUnverified
	}
	return row.Evidence, row.Evidence
}

// checkRows compares each row of the earlier matrix with label, which origin
// took from its listing row. A missing or different row is unverified in the
// rerun, and so are the discovery steps that depend on it. A disputed detail row
// also means that no stored detail is accepted.
func (r *runner) checkRows(stored Matrix, label string) {
	if label == EvidenceUnverified {
		return // every row already is
	}
	matrix := &r.report.Matrix
	disputed := map[string]bool{}
	for _, step := range allSteps {
		if row := stored.Row(step); row == nil || row.Evidence != label {
			disputed[step] = true
			matrix.Row(step).Evidence = EvidenceUnverified
		}
	}
	r.detailDisputed = disputed[StepDetail]
	if disputed[StepDetail] {
		matrix.Row(StepRelationships).Evidence = EvidenceUnverified
	}
	if disputed[StepDetail] || disputed[StepRelationships] {
		matrix.Row(StepMatchIDs).Evidence = EvidenceUnverified
	}
	if disputed[StepRelationships] || disputed[StepMatchIDs] {
		matrix.Row(StepRelationships).fail(ReasonEvidenceUnproven) // so the rerun is incomplete
	}
}

// sameOrigin reports whether the evidence in a sidecar is that of the run.
func (r *runner) sameOrigin(evidence string) bool {
	return r.evidence != EvidenceUnverified && evidence == r.evidence
}

// labelReused takes the live label from rows about files that this run found on
// disk, unless fromRun is an earlier run that proves it. The manifest of a pair
// does not say where its files came from. Mock rows never claim to be live, so
// they keep their label.
func (r *runner) labelReused(fromRun string) {
	matrix := &r.report.Matrix
	for _, step := range []string{StepMatch, StepAsset, StepTelemetry} {
		row := matrix.Row(step)
		if row.Evidence == EvidenceLive && row.Reused > 0 && !r.provenLive(fromRun, step) {
			row.Evidence = EvidenceUnverified
		}
	}
	if match := matrix.Row(StepMatch); match.Evidence == EvidenceUnverified {
		matrix.Row(StepMetadata).Evidence = EvidenceUnverified // read from the match document
	}
}

// provenLive reports whether an earlier run did a step live itself, and the
// pair is still the one that it recorded in its sources.jsonl.
func (r *runner) provenLive(fromRun, step string) bool {
	if fromRun == r.opts.RunID || len(r.report.Records) != 1 {
		return false
	}
	matrix, ok := r.storedMatrix(fromRun)
	if !ok {
		return false
	}
	row := matrix.Row(step)
	if row == nil || row.Evidence != EvidenceLive || row.Succeeded == 0 || row.Reused > 0 {
		return false
	}
	record := r.report.Records[0]
	manifest, err := r.store.Read(storage.Manifests, record.Shard, record.MatchID)
	if err != nil {
		return false
	}
	sources, err := os.ReadFile(storage.SourcesPath(r.opts.DataDir, fromRun))
	if err != nil {
		return false
	}
	for _, line := range bytes.Split(sources, []byte("\n")) {
		var source Source
		if json.Unmarshal(line, &source) == nil && source.Shard == record.Shard && source.MatchID == record.MatchID {
			return source.ManifestSHA256 == storage.DigestOf(manifest).SHA256
		}
	}
	return false
}

// reuse records in the discovery rows of a rerun what is proven on disk.
func (r *runner) reuse(ev evidence) {
	listing, detail, relations := r.report.Matrix.Row(StepListing), r.report.Matrix.Row(StepDetail), r.report.Matrix.Row(StepRelationships)
	if !ev.listingOK {
		listing.Evidence = EvidenceUnverified
	}
	if ev.lost || ev.details < ev.tournaments {
		detail.Evidence = EvidenceUnverified
		relations.Evidence = EvidenceUnverified
		r.report.Matrix.Row(StepMatchIDs).Evidence = EvidenceUnverified
	}
	if ev.listingOK {
		listing.Reused++
		listing.Scope = fmt.Sprintf("%d distinct", ev.listed)
	} else {
		listing.fail(ReasonEvidenceUnproven)
	}
	detail.Reused = ev.details
	detail.Scope = fmt.Sprintf("%d distinct tournaments", ev.tournaments)
	if r.sampled {
		detail.Scope = scopeSelected
	}
	for i := ev.details; i < ev.tournaments; i++ {
		detail.fail(ReasonEvidenceUnproven)
	}
	relations.Reused = ev.linked
	for i := 0; i < ev.unrelated; i++ {
		relations.fail(ReasonFieldMissing)
		relations.missing("data.relationships.matches.data")
	}
	for i := 0; i < ev.disagree; i++ {
		relations.fail(ReasonEvidenceUnproven)
	}
}
