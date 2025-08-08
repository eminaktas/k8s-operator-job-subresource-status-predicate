/*
Copyright 2025.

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

package controller

import (
	"context"
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	cachev1alpha1 "github.com/example/memcached-operator/api/v1alpha1"
)

// MemcachedReconciler reconciles a Memcached object
type MemcachedReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// memcachedPred triggers reconcile on spec generation changes or JobStatus updates.
var memcachedPred = predicate.Funcs{
	CreateFunc: func(e event.CreateEvent) bool {
		fmt.Println("memcached create func")
		return true
	},
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldObj := e.ObjectOld.(*cachev1alpha1.Memcached)
		newObj := e.ObjectNew.(*cachev1alpha1.Memcached)
		// Reconcile on spec changes or JobStatus Succeeded changes.
		if oldObj.Generation != newObj.Generation {
			fmt.Println("memcached update generation")
			return true
		}
		return false
	},
	DeleteFunc: func(e event.DeleteEvent) bool {
		return false
	},
	GenericFunc: func(e event.GenericEvent) bool {
		return false
	},
}

// jobPred triggers reconcile on spec generation changes or JobStatus updates.
var jobPred = predicate.Funcs{
	CreateFunc: func(e event.CreateEvent) bool {
		fmt.Println("job create func")
		return true
	},
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldObj := e.ObjectOld.(*batchv1.Job)
		newObj := e.ObjectNew.(*batchv1.Job)
		// Reconcile on spec changes or JobStatus Succeeded changes.
		if oldObj.Generation != newObj.Generation {
			fmt.Println("job update generation")
			return true
		}
		// Reconcile on Job status changes: Active, Succeeded, and Failed counts.
		if oldObj.Status.Active != newObj.Status.Active ||
			oldObj.Status.Succeeded != newObj.Status.Succeeded ||
			oldObj.Status.Failed != newObj.Status.Failed {
			fmt.Println("job update status")
			return true
		}
		return false
	},
	DeleteFunc: func(e event.DeleteEvent) bool {
		return false
	},
	GenericFunc: func(e event.GenericEvent) bool {
		return false
	},
}

// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cache.example.com,resources=memcacheds,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cache.example.com,resources=memcacheds/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cache.example.com,resources=memcacheds/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Memcached object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *MemcachedReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	log.Info("Memcached Reconciles")

	// Fetch the Memcached instance
	var memcached cachev1alpha1.Memcached
	if err := r.Get(ctx, req.NamespacedName, &memcached); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Define the Job object
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-job", memcached.Name),
			Namespace: req.Namespace,
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"job-name": fmt.Sprintf("%s-job", memcached.Name)},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyOnFailure,
					Containers: []corev1.Container{{
						Name:    "example",
						Image:   "busybox",
						Command: []string{"sleep", "5s"},
					}},
				},
			},
		},
	}
	// Set owner reference so the Job is deleted when the CR is deleted
	if err := ctrl.SetControllerReference(&memcached, job, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	// Check if the Job already exists
	found := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Name: job.Name, Namespace: job.Namespace}, found)
	if err != nil && apierrors.IsNotFound(err) {
		log.Info("Creating Job for Memcached", "Job.Namespace", job.Namespace, "Job.Name", job.Name)
		if err := r.Create(ctx, job); err != nil {
			return ctrl.Result{}, err
		}
		// Job created - requeue to check status
		// return ctrl.Result{RequeueAfter: time.Second * 10}, nil
		return ctrl.Result{}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}

	// Update Memcached status with Job status
	memcached.Status.JobStatus = found.Status
	if err := r.Status().Update(ctx, &memcached); err != nil {
		return ctrl.Result{}, err
	}

	// This can be another option
	// If the Job has not completed, requeue
	// if found.Status.Succeeded < 1 {
	// 	return ctrl.Result{RequeueAfter: time.Second * 10}, nil
	// }

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *MemcachedReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cachev1alpha1.Memcached{}, builder.WithPredicates(memcachedPred)).
		Owns(&batchv1.Job{}, builder.WithPredicates(jobPred)).
		Named("memcached").
		Complete(r)
}
