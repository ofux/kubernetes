/*
Copyright 2020 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package nodeaffinity

import (
	"fmt"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

type NodeSelector struct {
	lazy LazyErrorNodeSelector
}

type LazyErrorNodeSelector struct {
	terms []nodeSelectorTerm
}

func NewNodeSelector(ns *v1.NodeSelector, opts ...field.PathOption) (*NodeSelector, error) {
	lazy := NewLazyErrorNodeSelector(ns, opts...)

	// For non-lazy selector, we need to validate all terms upfront
	// Collect all errors from all terms
	var allErrs []error
	for _, term := range lazy.terms {
		if len(term.parseErrs) > 0 {
			allErrs = append(allErrs, term.parseErrs...)
		}
	}

	if len(allErrs) > 0 {
		return nil, errors.NewAggregate(allErrs)
	}

	return &NodeSelector{lazy: *lazy}, nil
}

func NewLazyErrorNodeSelector(ns *v1.NodeSelector, opts ...field.PathOption) *LazyErrorNodeSelector {
	if ns == nil {
		return &LazyErrorNodeSelector{terms: nil}
	}

	path := field.ToPath(opts...)

	var terms []nodeSelectorTerm
	for i, term := range ns.NodeSelectorTerms {
		termPath := path.Child("nodeSelectorTerms").Index(i)
		terms = append(terms, newNodeSelectorTerm(&term, termPath))
	}

	return &LazyErrorNodeSelector{terms: terms}
}

func (ns *NodeSelector) Match(node *v1.Node) bool {
	match, _ := ns.lazy.Match(node)
	return match
}

func (ns *LazyErrorNodeSelector) Match(node *v1.Node) (bool, error) {
	// Nil node doesn't match
	if node == nil {
		return false, nil
	}

	// Extract node labels and fields
	nodeLabels := labels.Set(node.Labels)
	nodeFields := extractNodeFields(node)

	// Empty or nil terms match nothing
	if len(ns.terms) == 0 {
		return false, nil
	}

	// NodeSelectorTerms are ORed - any single term matching results in overall match
	// In lazy error mode, only report errors if no terms match
	var allErrs []error
	for _, term := range ns.terms {
		match, errs := term.match(nodeLabels, nodeFields)
		if match {
			// At least one term matched, return success
			return true, nil
		}
		if len(errs) > 0 {
			allErrs = append(allErrs, errs...)
		}
	}

	// No terms matched. If there were errors, return them (lazy error mode)
	if len(allErrs) > 0 {
		return false, errors.NewAggregate(allErrs)
	}

	return false, nil
}

type PreferredSchedulingTerms struct {
	terms []preferredSchedulingTerm
}

func NewPreferredSchedulingTerms(terms []v1.PreferredSchedulingTerm, opts ...field.PathOption) (*PreferredSchedulingTerms, error) {
	if len(terms) == 0 {
		return &PreferredSchedulingTerms{}, nil
	}

	path := field.ToPath(opts...)
	var prefTerms []preferredSchedulingTerm
	var allErrs []error

	for i, term := range terms {
		// Skip terms with weight 0
		if term.Weight == 0 {
			continue
		}

		termPath := path.Index(i).Child("preference")
		nodeTerm := newNodeSelectorTerm(&term.Preference, termPath)

		// Collect errors from this term
		if len(nodeTerm.parseErrs) > 0 {
			allErrs = append(allErrs, nodeTerm.parseErrs...)
		}

		prefTerms = append(prefTerms, preferredSchedulingTerm{
			nodeSelectorTerm: nodeTerm,
			weight:           int(term.Weight),
		})
	}

	if len(allErrs) > 0 {
		return nil, errors.NewAggregate(allErrs)
	}

	return &PreferredSchedulingTerms{terms: prefTerms}, nil
}

func (t *PreferredSchedulingTerms) Score(node *v1.Node) int64 {
	if node == nil {
		return 0
	}

	nodeLabels := labels.Set(node.Labels)
	nodeFields := extractNodeFields(node)

	var score int64
	for _, term := range t.terms {
		// Check if this term matches
		match, _ := term.match(nodeLabels, nodeFields)
		if match {
			score += int64(term.weight)
		}
		// Non-matching terms contribute 0 to the score
	}

	return score
}

func isEmptyNodeSelectorTerm(term *v1.NodeSelectorTerm) bool {
	return len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0
}

func extractNodeFields(n *v1.Node) fields.Set {
	if n == nil {
		return nil
	}
	return fields.Set{
		"metadata.name": n.Name,
	}
}

type nodeSelectorTerm struct {
	matchLabels labels.Selector
	matchFields fields.Selector
	parseErrs   []error
}

func newNodeSelectorTerm(term *v1.NodeSelectorTerm, path *field.Path) nodeSelectorTerm {
	var errs []error

	// Parse label match expressions
	labelSelector, labelErrs := nodeSelectorRequirementsAsSelector(term.MatchExpressions, path.Child("matchExpressions"))
	if len(labelErrs) > 0 {
		errs = append(errs, labelErrs...)
	}

	// Parse field match expressions
	fieldSelector, fieldErrs := nodeSelectorRequirementsAsFieldSelector(term.MatchFields, path.Child("matchFields"))
	if len(fieldErrs) > 0 {
		errs = append(errs, fieldErrs...)
	}

	return nodeSelectorTerm{
		matchLabels: labelSelector,
		matchFields: fieldSelector,
		parseErrs:   errs,
	}
}

func (t *nodeSelectorTerm) match(nodeLabels labels.Set, nodeFields fields.Set) (bool, []error) {
	// If there were parse errors, return them
	if len(t.parseErrs) > 0 {
		return false, t.parseErrs
	}

	// Both matchLabels and matchFields must match (AND logic)
	// If matchLabels is nil/Nothing, it doesn't match
	if t.matchLabels == nil || !t.matchLabels.Matches(nodeLabels) {
		return false, nil
	}

	// If matchFields is nil/Nothing, it doesn't match
	if t.matchFields == nil || !t.matchFields.Matches(nodeFields) {
		return false, nil
	}

	return true, nil
}

var validSelectorOperators = []v1.NodeSelectorOperator{
	v1.NodeSelectorOpIn,
	v1.NodeSelectorOpNotIn,
	v1.NodeSelectorOpExists,
	v1.NodeSelectorOpDoesNotExist,
	v1.NodeSelectorOpGt,
	v1.NodeSelectorOpLt,
}

func nodeSelectorRequirementsAsSelector(nsm []v1.NodeSelectorRequirement, path *field.Path) (labels.Selector, []error) {
	if len(nsm) == 0 {
		return labels.Nothing(), nil
	}

	selector := labels.NewSelector()
	var errs []error

	for i, expr := range nsm {
		exprPath := path.Index(i)

		// Validate key
		if errMsgs := validation.IsQualifiedName(expr.Key); len(errMsgs) > 0 {
			errs = append(errs, field.Invalid(exprPath.Child("key"), expr.Key, fmt.Sprintf("invalid label key: %v", errMsgs)))
			continue
		}

		// Check if operator is valid
		var op selection.Operator
		switch expr.Operator {
		case v1.NodeSelectorOpIn:
			op = selection.In
		case v1.NodeSelectorOpNotIn:
			op = selection.NotIn
		case v1.NodeSelectorOpExists:
			op = selection.Exists
			// Validate that values is empty for Exists
			if len(expr.Values) != 0 {
				errs = append(errs, field.Invalid(exprPath.Child("values"), expr.Values, "values set must be empty for exists and does not exist"))
				continue
			}
		case v1.NodeSelectorOpDoesNotExist:
			op = selection.DoesNotExist
			// Validate that values is empty for DoesNotExist
			if len(expr.Values) != 0 {
				errs = append(errs, field.Invalid(exprPath.Child("values"), expr.Values, "values set must be empty for exists and does not exist"))
				continue
			}
		case v1.NodeSelectorOpGt:
			op = selection.GreaterThan
		case v1.NodeSelectorOpLt:
			op = selection.LessThan
		default:
			errs = append(errs, field.NotSupported(exprPath.Child("operator"), expr.Operator, validSelectorOperators))
			continue
		}

		// Validate values
		for j, value := range expr.Values {
			if errMsgs := validation.IsValidLabelValue(value); len(errMsgs) > 0 {
				errs = append(errs, field.Invalid(exprPath.Child("values").Index(j), value, fmt.Sprintf("invalid label value: %v", errMsgs)))
			}
		}

		// Create requirement
		r, err := labels.NewRequirement(expr.Key, op, expr.Values)
		if err != nil {
			errs = append(errs, field.Invalid(exprPath, expr, err.Error()))
			continue
		}

		selector = selector.Add(*r)
	}

	if len(errs) > 0 {
		return nil, errs
	}

	return selector, nil
}

var validFieldSelectorOperators = []v1.NodeSelectorOperator{
	v1.NodeSelectorOpIn,
	v1.NodeSelectorOpNotIn,
}

func nodeSelectorRequirementsAsFieldSelector(nsr []v1.NodeSelectorRequirement, path *field.Path) (fields.Selector, []error) {
	if len(nsr) == 0 {
		return fields.Nothing(), nil
	}

	var selectors []fields.Selector
	var errs []error

	for i, expr := range nsr {
		exprPath := path.Index(i)

		// Only support metadata.name field
		if expr.Key != "metadata.name" {
			errs = append(errs, field.NotSupported(exprPath.Child("key"), expr.Key, []string{"metadata.name"}))
			continue
		}

		// Check if operator is valid
		switch expr.Operator {
		case v1.NodeSelectorOpIn, v1.NodeSelectorOpNotIn:
			// Valid operators for field selectors
		default:
			errs = append(errs, field.NotSupported(exprPath.Child("operator"), expr.Operator, validFieldSelectorOperators))
			continue
		}

		// Field selectors must have exactly one value
		if len(expr.Values) != 1 {
			errs = append(errs, field.Invalid(exprPath.Child("values"), expr.Values, "must have one element"))
			continue
		}

		// Create field selector
		var sel fields.Selector
		if expr.Operator == v1.NodeSelectorOpIn {
			sel = fields.OneTermEqualSelector(expr.Key, expr.Values[0])
		} else { // NotIn
			sel = fields.OneTermNotEqualSelector(expr.Key, expr.Values[0])
		}
		selectors = append(selectors, sel)
	}

	if len(errs) > 0 {
		return nil, errs
	}

	// AND all field selectors together
	if len(selectors) == 0 {
		return fields.Nothing(), nil
	}
	return fields.AndSelectors(selectors...), nil
}

type preferredSchedulingTerm struct {
	nodeSelectorTerm
	weight int
}

type RequiredNodeAffinity struct {
	labelSelector labels.Selector
	nodeSelector  *LazyErrorNodeSelector
}

func GetRequiredNodeAffinity(pod *v1.Pod) RequiredNodeAffinity {
	// Extract nodeSelector (the old-style label map selector)
	var labelSelector labels.Selector
	if len(pod.Spec.NodeSelector) > 0 {
		labelSelector = labels.SelectorFromSet(pod.Spec.NodeSelector)
	}

	// Extract nodeAffinity selector
	var nodeSelector *LazyErrorNodeSelector
	if pod.Spec.Affinity != nil &&
		pod.Spec.Affinity.NodeAffinity != nil &&
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		nodeSelector = NewLazyErrorNodeSelector(
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
		)
	}

	return RequiredNodeAffinity{
		labelSelector: labelSelector,
		nodeSelector:  nodeSelector,
	}
}

func (s RequiredNodeAffinity) Match(node *v1.Node) (bool, error) {
	if node == nil {
		return false, nil
	}

	// Both nodeSelector (label map) and nodeAffinity selector must match
	// Missing nodeSelector or nodeAffinity is treated as matching all nodes

	// Check old-style nodeSelector (label map)
	if s.labelSelector != nil {
		if !s.labelSelector.Matches(labels.Set(node.Labels)) {
			return false, nil
		}
	}

	// Check nodeAffinity selector
	if s.nodeSelector != nil {
		match, err := s.nodeSelector.Match(node)
		if err != nil {
			return false, err
		}
		if !match {
			return false, nil
		}
	}

	return true, nil
}
