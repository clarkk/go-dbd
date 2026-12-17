package sqlc

import (
	"fmt"
	"strings"
)

type (
	Select_calc_query struct {
		terms		[]select_calc_term
	}
	
	select_calc_term struct {
		operator	byte
		query		*Select_query
	}
)

func Select_calc(query *Select_query) *Select_calc_query {
	return &Select_calc_query{
		terms: []select_calc_term{
			{0, query},
		},
	}
}

func (q *Select_calc_query) Add(query *Select_query) *Select_calc_query {
	q.terms = append(q.terms, select_calc_term{'+', query})
	return q
}

func (q *Select_calc_query) Sub(query *Select_query) *Select_calc_query {
	q.terms = append(q.terms, select_calc_term{'-', query})
	return q
}

func (q *Select_calc_query) Compile() (string, []any, error){
	var (
		sb		strings.Builder
		data	[]any
	)
	
	if len(q.terms) == 0 {
		return "", nil, fmt.Errorf("No calculation terms")
	}
	
	sb.WriteString("SELECT\n")
	
	for i, term := range q.terms {
		if term.query == nil {
			return "", nil, fmt.Errorf("Missing calculation query")
		}
		
		if len(term.query.select_fields) != 1 {
			return "", nil, fmt.Errorf("Calculation query must select exactly one field")
		}
		
		query, values, err := term.query.Compile()
		if err != nil {
			return "", nil, err
		}
		
		if i > 0 {
			sb.WriteByte('\n')
			sb.WriteByte(term.operator)
			sb.WriteByte('\n')
		}
		
		sb.WriteByte('(')
		sb.WriteString(strings.TrimSpace(query))
		sb.WriteByte(')')
		
		data = append(data, values...)
	}

	return sb.String(), data, nil
}