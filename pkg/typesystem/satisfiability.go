package typesystem

import (
	"fmt"
	"sort"
	"strings"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"
)

// The satisfiability checks in this file are deliberately conservative. A relation is reported as
// unsatisfiable only when its rewrite provably denotes the empty set. If an expression is malformed,
// recursive, or otherwise cannot be analyzed completely, the analysis returns an unknown result
// instead of guessing. This prevents crafted models from producing false positives.

type relationKey struct {
	objectType string
	relation   string
}

type satisfiabilityResult struct {
	known bool
	empty bool

	// subjectTypes contains the terminal subject types that can satisfy the expression. complete is
	// false when the expression could produce additional subject types that were not analyzed.
	subjectTypes map[string]struct{}
	complete     bool

	reason string
}

func unknownSatisfiability() satisfiabilityResult {
	return satisfiabilityResult{}
}

func emptySatisfiability(reason string) satisfiabilityResult {
	return satisfiabilityResult{
		known:        true,
		empty:        true,
		subjectTypes: map[string]struct{}{},
		complete:     true,
		reason:       reason,
	}
}

type satisfiabilityAnalyzer struct {
	typesystem *TypeSystem
	memo       map[relationKey]satisfiabilityResult
	visiting   map[relationKey]bool
}

func newSatisfiabilityAnalyzer(typesystem *TypeSystem) *satisfiabilityAnalyzer {
	return &satisfiabilityAnalyzer{
		typesystem: typesystem,
		memo:       make(map[relationKey]satisfiabilityResult),
		visiting:   make(map[relationKey]bool),
	}
}

// rewriteHasSetOperation reports whether a rewrite contains an intersection or difference. Existing
// entrypoint validation already proves that direct, computed, TTU, and union-only rewrites cannot be
// empty, so the more expensive symbolic analysis is only needed for these operators.
func rewriteHasSetOperation(rewrite *openfgav1.Userset) bool {
	switch rw := rewrite.GetUserset().(type) {
	case *openfgav1.Userset_Union:
		for _, child := range rw.Union.GetChild() {
			if rewriteHasSetOperation(child) {
				return true
			}
		}
	case *openfgav1.Userset_Intersection:
		return true
	case *openfgav1.Userset_Difference:
		return true
	}

	return false
}

// checkRelation returns a diagnostic when relationName provably evaluates to the empty set. The
// caller must run the normal rewrite and type-restriction validations first.
func (a *satisfiabilityAnalyzer) checkRelation(rewrite *openfgav1.Userset, objectType, relationName string) (bool, string) {
	if !rewriteHasSetOperation(rewrite) {
		return false, ""
	}

	result := a.analyzeRelation(objectType, relationName)
	if result.known && result.empty {
		return true, result.reason
	}

	return false, ""
}

func (a *satisfiabilityAnalyzer) analyzeRelation(objectType, relationName string) satisfiabilityResult {
	key := relationKey{objectType: objectType, relation: relationName}
	if result, ok := a.memo[key]; ok {
		return result
	}

	if a.visiting[key] {
		// Recursive TTUs and cycles need a least fixed point to analyze precisely. Returning unknown
		// keeps this pass conservative; the existing entrypoint and cycle validators handle recursion.
		return unknownSatisfiability()
	}

	relation, err := a.typesystem.GetRelation(objectType, relationName)
	if err != nil {
		return unknownSatisfiability()
	}

	a.visiting[key] = true
	result := a.analyzeRewrite(key, relation.GetRewrite())
	delete(a.visiting, key)

	a.memo[key] = result
	return result
}

func (a *satisfiabilityAnalyzer) analyzeRewrite(key relationKey, rewrite *openfgav1.Userset) satisfiabilityResult {
	switch rw := rewrite.GetUserset().(type) {
	case *openfgav1.Userset_This:
		return a.analyzeThis(key)
	case *openfgav1.Userset_ComputedUserset:
		computed := rw.ComputedUserset.GetRelation()
		result := a.analyzeRelation(key.objectType, computed)
		if !result.known {
			return result
		}
		if result.empty {
			return emptySatisfiability(fmt.Sprintf("computed relation '%s#%s' is unsatisfiable: %s",
				key.objectType, computed, result.reason))
		}
		return result
	case *openfgav1.Userset_TupleToUserset:
		return a.analyzeTupleToUserset(key, rw.TupleToUserset)
	case *openfgav1.Userset_Union:
		return a.analyzeUnion(key, rw.Union.GetChild())
	case *openfgav1.Userset_Intersection:
		return a.analyzeIntersection(key, rw.Intersection.GetChild())
	case *openfgav1.Userset_Difference:
		return a.analyzeDifference(key, rw.Difference)
	default:
		return unknownSatisfiability()
	}
}

func (a *satisfiabilityAnalyzer) analyzeThis(key relationKey) satisfiabilityResult {
	relation, err := a.typesystem.GetRelation(key.objectType, key.relation)
	if err != nil {
		return unknownSatisfiability()
	}

	subjectTypes := make(map[string]struct{})
	complete := true
	var emptyTargets []string

	for _, related := range relation.GetTypeInfo().GetDirectlyRelatedUserTypes() {
		if related == nil {
			return unknownSatisfiability()
		}

		switch {
		case related.GetRelationOrWildcard() == nil:
			subjectTypes[related.GetType()] = struct{}{}
		case related.GetWildcard() != nil:
			subjectTypes[related.GetType()] = struct{}{}
		case related.GetRelation() != "":
			target := a.analyzeRelation(related.GetType(), related.GetRelation())
			if !target.known {
				complete = false
				continue
			}
			if target.empty {
				emptyTargets = append(emptyTargets, fmt.Sprintf("'%s#%s' is unsatisfiable: %s",
					related.GetType(), related.GetRelation(), target.reason))
				continue
			}
			for subjectType := range target.subjectTypes {
				subjectTypes[subjectType] = struct{}{}
			}
			complete = complete && target.complete
		default:
			// The relation_or_wildcard oneof is set, but it is neither a wildcard nor a relation.
			// Treat this as malformed rather than inferring that the relation is empty.
			return unknownSatisfiability()
		}
	}

	if len(subjectTypes) == 0 {
		if !complete {
			return unknownSatisfiability()
		}

		reason := "no directly related subject type can produce a tuple"
		if len(emptyTargets) > 0 {
			reason += ": " + strings.Join(emptyTargets, "; ")
		}
		return emptySatisfiability(reason)
	}

	return satisfiabilityResult{
		known:        true,
		subjectTypes: subjectTypes,
		complete:     complete,
	}
}

func (a *satisfiabilityAnalyzer) analyzeTupleToUserset(key relationKey, ttu *openfgav1.TupleToUserset) satisfiabilityResult {
	tuplesetRelation, err := a.typesystem.GetRelation(key.objectType, ttu.GetTupleset().GetRelation())
	if err != nil {
		return unknownSatisfiability()
	}

	computed := ttu.GetComputedUserset().GetRelation()
	subjectTypes := make(map[string]struct{})
	complete := true
	var emptyTargets []string

	for _, related := range tuplesetRelation.GetTypeInfo().GetDirectlyRelatedUserTypes() {
		if related == nil || related.GetRelation() != "" || related.GetWildcard() != nil {
			return unknownSatisfiability()
		}

		target := a.analyzeRelation(related.GetType(), computed)
		if !target.known {
			complete = false
			continue
		}
		if target.empty {
			emptyTargets = append(emptyTargets, fmt.Sprintf("'%s#%s' is unsatisfiable: %s",
				related.GetType(), computed, target.reason))
			continue
		}

		for subjectType := range target.subjectTypes {
			subjectTypes[subjectType] = struct{}{}
		}
		complete = complete && target.complete
	}

	if len(subjectTypes) == 0 {
		if !complete {
			return unknownSatisfiability()
		}

		reason := fmt.Sprintf("tuple-to-userset '%s from %s' has no satisfiable target relation",
			computed, ttu.GetTupleset().GetRelation())
		if len(emptyTargets) > 0 {
			reason += ": " + strings.Join(emptyTargets, "; ")
		}
		return emptySatisfiability(reason)
	}

	return satisfiabilityResult{
		known:        true,
		subjectTypes: subjectTypes,
		complete:     complete,
	}
}

func (a *satisfiabilityAnalyzer) analyzeUnion(key relationKey, children []*openfgav1.Userset) satisfiabilityResult {
	subjectTypes := make(map[string]struct{})
	complete := true
	allKnownEmpty := true
	var emptyReasons []string

	for _, child := range children {
		result := a.analyzeRewrite(key, child)
		if !result.known {
			allKnownEmpty = false
			complete = false
			continue
		}
		if result.empty {
			emptyReasons = append(emptyReasons, result.reason)
			continue
		}

		allKnownEmpty = false
		complete = complete && result.complete
		for subjectType := range result.subjectTypes {
			subjectTypes[subjectType] = struct{}{}
		}
	}

	if allKnownEmpty {
		return emptySatisfiability("every union operand is unsatisfiable: " + strings.Join(emptyReasons, "; "))
	}

	if len(subjectTypes) == 0 && !complete {
		return unknownSatisfiability()
	}

	return satisfiabilityResult{
		known:        true,
		subjectTypes: subjectTypes,
		complete:     complete,
	}
}

func (a *satisfiabilityAnalyzer) analyzeIntersection(key relationKey, children []*openfgav1.Userset) satisfiabilityResult {
	if len(children) == 0 {
		return unknownSatisfiability()
	}

	results := make([]satisfiabilityResult, 0, len(children))
	canonicalChildren := make([]*canonicalExpr, len(children))

	for i, child := range children {
		result := a.analyzeRewrite(key, child)
		if result.known && result.empty {
			return emptySatisfiability(fmt.Sprintf("intersection operand is unsatisfiable: %s", result.reason))
		}
		if !result.known {
			// Do not use a partially analyzed intersection for disjoint-type reasoning.
			return unknownSatisfiability()
		}
		results = append(results, result)

		if expr, ok := a.canonicalizeRewrite(key, child, map[relationKey]bool{}); ok {
			canonicalChildren[i] = expr
		}
	}

	if empty, reason := intersectionExcludesDifference(canonicalChildren); empty {
		return emptySatisfiability(reason)
	}

	subjectTypes := cloneStringSet(results[0].subjectTypes)
	complete := results[0].complete
	for i := 1; i < len(results); i++ {
		if complete && results[i].complete {
			var disjoint bool
			subjectTypes, disjoint = intersectStringSets(subjectTypes, results[i].subjectTypes)
			if disjoint {
				return emptySatisfiability(fmt.Sprintf(
					"intersection operands have disjoint subject types (%s vs %s)",
					formatSubjectTypes(results[i-1].subjectTypes), formatSubjectTypes(results[i].subjectTypes)))
			}
		} else {
			subjectTypes = intersectStringSetsAllowingIncomplete(subjectTypes, results[i].subjectTypes)
			complete = false
		}
	}

	return satisfiabilityResult{
		known:        true,
		subjectTypes: subjectTypes,
		complete:     complete,
	}
}

func (a *satisfiabilityAnalyzer) analyzeDifference(key relationKey, difference *openfgav1.Difference) satisfiabilityResult {
	base := a.analyzeRewrite(key, difference.GetBase())
	if base.known && base.empty {
		return emptySatisfiability(fmt.Sprintf("difference base is unsatisfiable: %s", base.reason))
	}

	if baseExpr, baseOK := a.canonicalizeRewrite(key, difference.GetBase(), map[relationKey]bool{}); baseOK {
		if subtractExpr, subtractOK := a.canonicalizeRewrite(key, difference.GetSubtract(), map[relationKey]bool{}); subtractOK {
			if impliesExpr(baseExpr, subtractExpr) {
				return emptySatisfiability(fmt.Sprintf(
					"difference subtracts a superset of its base ('%s' is covered by '%s')",
					baseExpr.String(), subtractExpr.String()))
			}
		}
	}

	if !base.known {
		return unknownSatisfiability()
	}

	// A difference can only be non-empty when its base is non-empty. The subtract operand may remove
	// some subjects, but it cannot introduce a subject type that the base does not already admit.
	return satisfiabilityResult{
		known:        true,
		subjectTypes: base.subjectTypes,
		complete:     base.complete,
	}
}

func intersectionExcludesDifference(children []*canonicalExpr) (bool, string) {
	for i, child := range children {
		if child == nil || child.kind != canonicalDifference {
			continue
		}

		for j, other := range children {
			if i == j || other == nil {
				continue
			}
			if impliesExpr(other, child.subtract) {
				return true, fmt.Sprintf(
					"intersection contains a difference whose subtrahend is required by another operand ('%s' excludes '%s')",
					other.String(), child.String())
			}
		}
	}

	return false, ""
}

type canonicalKind int

const (
	canonicalAtom canonicalKind = iota
	canonicalUnion
	canonicalIntersection
	canonicalDifference
)

type canonicalExpr struct {
	kind       canonicalKind
	atom       string
	children   []*canonicalExpr
	base       *canonicalExpr
	subtract   *canonicalExpr
	cachedText string
}

func (e *canonicalExpr) String() string {
	if e == nil {
		return "<nil>"
	}
	if e.cachedText != "" {
		return e.cachedText
	}

	switch e.kind {
	case canonicalUnion:
		e.cachedText = "(" + joinCanonical(e.children, " or ") + ")"
	case canonicalIntersection:
		e.cachedText = "(" + joinCanonical(e.children, " and ") + ")"
	case canonicalDifference:
		e.cachedText = "(" + e.base.String() + " but not " + e.subtract.String() + ")"
	default:
		e.cachedText = e.atom
	}

	return e.cachedText
}

func joinCanonical(children []*canonicalExpr, separator string) string {
	parts := make([]string, 0, len(children))
	for _, child := range children {
		parts = append(parts, child.String())
	}
	return strings.Join(parts, separator)
}

func (a *satisfiabilityAnalyzer) canonicalizeRewrite(key relationKey, rewrite *openfgav1.Userset, visiting map[relationKey]bool) (*canonicalExpr, bool) {
	switch rw := rewrite.GetUserset().(type) {
	case *openfgav1.Userset_This:
		return &canonicalExpr{kind: canonicalAtom, atom: fmt.Sprintf("this(%q,%q)", key.objectType, key.relation)}, true
	case *openfgav1.Userset_ComputedUserset:
		targetKey := relationKey{objectType: key.objectType, relation: rw.ComputedUserset.GetRelation()}
		return a.canonicalizeRelation(targetKey, visiting)
	case *openfgav1.Userset_TupleToUserset:
		return &canonicalExpr{
			kind: canonicalAtom,
			atom: fmt.Sprintf("ttu(%q,%q,%q,%q)",
				key.objectType, key.relation,
				rw.TupleToUserset.GetComputedUserset().GetRelation(),
				rw.TupleToUserset.GetTupleset().GetRelation()),
		}, true
	case *openfgav1.Userset_Union:
		return a.canonicalizeSetOperation(canonicalUnion, key, rw.Union.GetChild(), visiting)
	case *openfgav1.Userset_Intersection:
		return a.canonicalizeSetOperation(canonicalIntersection, key, rw.Intersection.GetChild(), visiting)
	case *openfgav1.Userset_Difference:
		base, baseOK := a.canonicalizeRewrite(key, rw.Difference.GetBase(), visiting)
		subtract, subtractOK := a.canonicalizeRewrite(key, rw.Difference.GetSubtract(), visiting)
		if !baseOK || !subtractOK {
			return nil, false
		}
		return &canonicalExpr{kind: canonicalDifference, base: base, subtract: subtract}, true
	default:
		return nil, false
	}
}

func (a *satisfiabilityAnalyzer) canonicalizeSetOperation(kind canonicalKind, key relationKey, children []*openfgav1.Userset, visiting map[relationKey]bool) (*canonicalExpr, bool) {
	canonicalChildren := make([]*canonicalExpr, 0, len(children))
	seen := make(map[string]struct{}, len(children))

	for _, child := range children {
		expr, ok := a.canonicalizeRewrite(key, child, visiting)
		if !ok {
			return nil, false
		}

		if expr.kind == kind {
			for _, nested := range expr.children {
				if _, ok := seen[nested.String()]; ok {
					continue
				}
				seen[nested.String()] = struct{}{}
				canonicalChildren = append(canonicalChildren, nested)
			}
			continue
		}

		if _, ok := seen[expr.String()]; ok {
			continue
		}
		seen[expr.String()] = struct{}{}
		canonicalChildren = append(canonicalChildren, expr)
	}

	sort.Slice(canonicalChildren, func(i, j int) bool {
		return canonicalChildren[i].String() < canonicalChildren[j].String()
	})

	if len(canonicalChildren) == 1 {
		return canonicalChildren[0], true
	}

	return &canonicalExpr{kind: kind, children: canonicalChildren}, true
}

func (a *satisfiabilityAnalyzer) canonicalizeRelation(key relationKey, visiting map[relationKey]bool) (*canonicalExpr, bool) {
	if visiting[key] {
		return &canonicalExpr{kind: canonicalAtom, atom: fmt.Sprintf("relation(%q,%q)", key.objectType, key.relation)}, true
	}
	visiting[key] = true
	defer delete(visiting, key)

	relation, err := a.typesystem.GetRelation(key.objectType, key.relation)
	if err != nil {
		return nil, false
	}

	return a.canonicalizeRewrite(key, relation.GetRewrite(), visiting)
}

func impliesExpr(sub, super *canonicalExpr) bool {
	if sub == nil || super == nil {
		return false
	}
	if sub.String() == super.String() {
		return true
	}

	switch super.kind {
	case canonicalUnion:
		for _, child := range super.children {
			if impliesExpr(sub, child) {
				return true
			}
		}
		return false
	case canonicalIntersection:
		for _, child := range super.children {
			if !impliesExpr(sub, child) {
				return false
			}
		}
		return true
	}

	switch sub.kind {
	case canonicalUnion:
		for _, child := range sub.children {
			if !impliesExpr(child, super) {
				return false
			}
		}
		return true
	case canonicalIntersection:
		for _, child := range sub.children {
			if impliesExpr(child, super) {
				return true
			}
		}
		return false
	case canonicalDifference:
		// A \ B is always a subset of A.
		return impliesExpr(sub.base, super)
	}

	return false
}

func cloneStringSet(values map[string]struct{}) map[string]struct{} {
	cloned := make(map[string]struct{}, len(values))
	for value := range values {
		cloned[value] = struct{}{}
	}
	return cloned
}

func intersectStringSets(left, right map[string]struct{}) (map[string]struct{}, bool) {
	result := make(map[string]struct{})
	for value := range left {
		if _, ok := right[value]; ok {
			result[value] = struct{}{}
		}
	}
	return result, len(result) == 0
}

func intersectStringSetsAllowingIncomplete(left, right map[string]struct{}) map[string]struct{} {
	result := make(map[string]struct{})
	for value := range left {
		if _, ok := right[value]; ok {
			result[value] = struct{}{}
		}
	}
	return result
}

func formatSubjectTypes(subjectTypes map[string]struct{}) string {
	types := make([]string, 0, len(subjectTypes))
	for subjectType := range subjectTypes {
		types = append(types, subjectType)
	}
	sort.Strings(types)
	return "[" + strings.Join(types, ", ") + "]"
}
