package action

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/secoperator/sec-operator/internal/engine"
)

type K8sEventExecutor struct {
	client kubernetes.Interface
}

func NewK8sEventExecutor(client kubernetes.Interface) *K8sEventExecutor {
	return &K8sEventExecutor{client: client}
}

// Execute creates a K8s Event with the rendered template as message.
func (e *K8sEventExecutor) Execute(ctx context.Context, action engine.Action, triggerEvent engine.Event) error {
	messageBytes, err := renderTemplate(action.Template, triggerEvent)
	if err != nil {
		return fmt.Errorf("template rendering failed: %w", err)
	}

	message := string(messageBytes)
	if message == "" {
		message = "Correlation rule matched"
	}

	namespace := triggerEvent.Fields["namespace"]
	if namespace == "" {
		namespace = "default"
	}

	ruleName := action.Config["ruleName"]
	if ruleName == "" {
		ruleName = "sec-operator"
	}

	now := time.Now()
	k8sEvent := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "sec-operator-",
			Namespace:    namespace,
		},
		Reason:  "CorrelationMatched",
		Message: message,
		Type:    "Warning",
		Source: corev1.EventSource{
			Component: "sec-operator",
		},
		FirstTimestamp: metav1.NewTime(now),
		LastTimestamp:  metav1.NewTime(now),
		Count:          1,
		InvolvedObject: corev1.ObjectReference{
			APIVersion: "sec.io/v1alpha1",
			Kind:       "CorrelationRule",
			Namespace:  namespace,
			Name:       ruleName,
		},
	}

	_, err = e.client.CoreV1().Events(namespace).Create(ctx, k8sEvent, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("failed to create k8s event: %w", err)
	}

	slog.Debug("k8sevent: created event",
		"namespace", namespace,
		"message", message,
	)

	return nil
}
