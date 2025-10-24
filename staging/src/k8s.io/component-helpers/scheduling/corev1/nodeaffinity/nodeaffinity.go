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
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

type NodeSelector struct {
	lazy LazyErrorNodeSelector
}

type LazyErrorNodeSelector struct {
	terms []nodeSelectorTerm
}

func NewNodeSelector(ns *v1.NodeSelector, opts ...field.PathOption) (*NodeSelector, error) {
	path := field.ToPath(opts...)
	var allErrs []error

	parsedTerms := []nodeSelectorTerm{}
	path = path.Child("nodeSelectorTerms")
	for i, term := range ns.NodeSelectorTerms {
		if isEmptyNodeSelectorTerm(&term) {
			continue
		}
		parsedTerm := newNodeSelectorTerm(&term, path.Index(i))
		parsedTerms = append(parsedTerms, parsedTerm)
		allErrs = append(allErrs, parsedTerm.parseErrs...)
	}

	if len(allErrs) > 0 {
		return nil, errors.NewAggregate(allErrs)
	}

	return &NodeSelector{
		lazy: LazyErrorNodeSelector{terms: parsedTerms},
	}, nil
}

func NewLazyErrorNodeSelector(ns *v1.NodeSelector, opts ...field.PathOption) *LazyErrorNodeSelector {
	path := field.ToPath(opts...)

	var parsedTerms []nodeSelectorTerm
	path = path.Child("nodeSelectorTerms")
	for i, term := range ns.NodeSelectorTerms {
		if isEmptyNodeSelectorTerm(&term) {
			continue
		}
		parsedTerms = append(parsedTerms, newNodeSelectorTerm(&term, path.Index(i)))
	}

	return &LazyErrorNodeSelector{
		terms: parsedTerms,
	}
}

func (ns *NodeSelector) Match(node *v1.Node) bool {
	match, _ := ns.lazy.Match(node)
	return match
}

func (ns *LazyErrorNodeSelector) Match(node *v1.Node) (bool, error) {
	if node == nil {
		return false, nil
	}

	nodeLabels := labels.Set(node.Labels)
	nodeFields := extractNodeFields(node)

	var allErrs []error
	for _, term := range ns.terms {
		match, errs := term.match(nodeLabels, nodeFields)
		if match {
			return true, nil
		}
		allErrs = append(allErrs, errs...)
	}

	// Return errors only if no terms matched
	if len(allErrs) > 0 {
		return false, errors.NewAggregate(allErrs)
	}
	return false, nil
}

type PreferredSchedulingTerms struct {
	terms []preferredSchedulingTerm
}

func NewPreferredSchedulingTerms(terms []v1.PreferredSchedulingTerm, opts ...field.PathOption) (*PreferredSchedulingTerms, error) {
	path := field.ToPath(opts...)
	var allErrs []error
	var parsedTerms []preferredSchedulingTerm

	for i, term := range terms {
		if term.Weight == 0 {
			continue
		}
		if isEmptyNodeSelectorTerm(&term.Preference) {
			continue
		}

		parsedTerm := newNodeSelectorTerm(&term.Preference, path.Index(i))
		allErrs = append(allErrs, parsedTerm.parseErrs...)

		parsedTerms = append(parsedTerms, preferredSchedulingTerm{
			nodeSelectorTerm: parsedTerm,
			weight:           int(term.Weight),
		})
	}

	if len(allErrs) > 0 {
		return nil, errors.NewAggregate(allErrs)
	}

	return &PreferredSchedulingTerms{
		terms: parsedTerms,
	}, nil
}

func (t *PreferredSchedulingTerms) Score(node *v1.Node) int64 {
	var score int64
	nodeLabels := labels.Set(node.Labels)
	nodeFields := extractNodeFields(node)

	for _, term := range t.terms {
		match, _ := term.match(nodeLabels, nodeFields)
		if match {
			score += int64(term.weight)
		}
	}
	return score
}

func isEmptyNodeSelectorTerm(term *v1.NodeSelectorTerm) bool {
	return len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0
}

func extractNodeFields(n *v1.Node) fields.Set {
	return fields.Set{"metadata.name": n.Name}
}

type nodeSelectorTerm struct {
	matchLabels labels.Selector
	matchFields fields.Selector
	parseErrs   []error
}

func newNodeSelectorTerm(term *v1.NodeSelectorTerm, path *field.Path) nodeSelectorTerm {
	var parsedTerm nodeSelectorTerm
	var errs []error

	if len(term.MatchExpressions) > 0 {
		selector, labelErrs := nodeSelectorRequirementsAsSelector(term.MatchExpressions, path.Child("matchExpressions"))
		parsedTerm.matchLabels = selector
		errs = append(errs, labelErrs...)
	}

	if len(term.MatchFields) > 0 {
		selector, fieldErrs := nodeSelectorRequirementsAsFieldSelector(term.MatchFields, path.Child("matchFields"))
		parsedTerm.matchFields = selector
		errs = append(errs, fieldErrs...)
	}

	parsedTerm.parseErrs = errs
	return parsedTerm
}

func (t *nodeSelectorTerm) match(nodeLabels labels.Set, nodeFields fields.Set) (bool, []error) {
	if len(t.parseErrs) > 0 {
		return false, t.parseErrs
	}

	if t.matchLabels != nil {
		if !t.matchLabels.Matches(nodeLabels) {
			return false, nil
		}
	}

	if t.matchFields != nil {
		if len(nodeFields) == 0 || !t.matchFields.Matches(nodeFields) {
			return false, nil
		}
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
		var op selection.Operator
		switch expr.Operator {
		case v1.NodeSelectorOpIn:
			op = selection.In
		case v1.NodeSelectorOpNotIn:
			op = selection.NotIn
		case v1.NodeSelectorOpExists:
			op = selection.Exists
			if len(expr.Values) != 0 {
				errs = append(errs, field.Invalid(path.Index(i).Child("values"), expr.Values, "values set must be empty for exists and does not exist"))
			}
		case v1.NodeSelectorOpDoesNotExist:
			op = selection.DoesNotExist
			if len(expr.Values) != 0 {
				errs = append(errs, field.Invalid(path.Index(i).Child("values"), expr.Values, "values set must be empty for exists and does not exist"))
			}
		case v1.NodeSelectorOpGt:
			op = selection.GreaterThan
		case v1.NodeSelectorOpLt:
			op = selection.LessThan
		default:
			errs = append(errs, field.NotSupported(path.Index(i).Child("operator"), expr.Operator, validSelectorOperators))
			continue
		}

		r, err := labels.NewRequirement(expr.Key, op, expr.Values)
		if err != nil {
			// labels.NewRequirement returns an errors.Aggregate containing field.Errors
			if agg, ok := err.(errors.Aggregate); ok {
				for _, e := range agg.Errors() {
					if fieldErr, ok := e.(*field.Error); ok {
						// Prepend our path to the field error's field
						newErr := field.Invalid(path.Index(i).Child(fieldErr.Field), fieldErr.BadValue, fieldErr.Detail)
						errs = append(errs, newErr)
					}
				}
			} else {
				errs = append(errs, field.Invalid(path.Index(i).Child("key"), expr.Key, err.Error()))
			}
		} else {
			selector = selector.Add(*r)
		}
	}

	return selector, errs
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
		switch expr.Operator {
		case v1.NodeSelectorOpIn:
			if len(expr.Values) != 1 {
				errs = append(errs, field.Invalid(path.Index(i).Child("values"), expr.Values, "must have one element"))
			} else {
				selectors = append(selectors, fields.OneTermEqualSelector(expr.Key, expr.Values[0]))
			}
		case v1.NodeSelectorOpNotIn:
			if len(expr.Values) != 1 {
				errs = append(errs, field.Invalid(path.Index(i).Child("values"), expr.Values, "must have one element"))
			} else {
				selectors = append(selectors, fields.OneTermNotEqualSelector(expr.Key, expr.Values[0]))
			}
		default:
			errs = append(errs, field.NotSupported(path.Index(i).Child("operator"), expr.Operator, validFieldSelectorOperators))
		}
	}

	if len(selectors) == 0 {
		return fields.Nothing(), errs
	}

	return fields.AndSelectors(selectors...), errs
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
	var selector labels.Selector
	if len(pod.Spec.NodeSelector) > 0 {
		selector = labels.SelectorFromSet(pod.Spec.NodeSelector)
	}

	var nodeSelector *LazyErrorNodeSelector
	if pod.Spec.Affinity != nil &&
		pod.Spec.Affinity.NodeAffinity != nil &&
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		nodeSelector = NewLazyErrorNodeSelector(
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution,
		)
	}

	return RequiredNodeAffinity{
		labelSelector: selector,
		nodeSelector:  nodeSelector,
	}
}

func (s RequiredNodeAffinity) Match(node *v1.Node) (bool, error) {
	if s.labelSelector != nil {
		if !s.labelSelector.Matches(labels.Set(node.Labels)) {
			return false, nil
		}
	}

	if s.nodeSelector != nil {
		return s.nodeSelector.Match(node)
	}

	return true, nil
}
