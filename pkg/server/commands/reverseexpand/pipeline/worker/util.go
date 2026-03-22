package worker

import "context"

func EdgeLabels(edge *Edge) (string, string) {
	src := "nil"
	dst := "nil"
	if edge != nil {
		src = edge.GetTo().GetUniqueLabel()
		dst = edge.GetFrom().GetUniqueLabel()
	}
	return src, dst
}

func DrainSender(sender Sender) {
	for {
		msg, ok := sender.Recv(context.Background())
		if !ok {
			break
		}
		msg.Done()
	}
}

func IsCyclical(edge *Edge) bool {
	if edge == nil {
		return false
	}
	return len(edge.GetRecursiveRelation()) > 0 || edge.IsPartOfTupleCycle()
}
