package pgxs

import (
	"errors"
	"fmt"
)

// ClusterRole — роль узла PostgreSQL в кластере шарда.
// Нулевое значение ClusterRole равно RoleMaster.
type ClusterRole int

const (
	// RoleMaster — мастер (primary): запись и строго согласованное чтение.
	// Корневой *Client и все его методы по умолчанию работают с этой ролью.
	RoleMaster ClusterRole = iota
	// RoleSync — синхронная реплика. Гарантии согласованности зависят от
	// настроек PostgreSQL (synchronous_commit, synchronous_standby_names).
	RoleSync
	// RoleAsync — асинхронная реплика с eventual consistency и возможным лагом.
	RoleAsync
)

// String возвращает строковое представление роли.
func (r ClusterRole) String() string {
	switch r {
	case RoleMaster:
		return "master"
	case RoleSync:
		return "sync"
	case RoleAsync:
		return "async"
	default:
		return fmt.Sprintf("ClusterRole(%d)", int(r))
	}
}

// valid сообщает, что роль относится к известным значениям ClusterRole.
func (r ClusterRole) valid() bool {
	return r >= RoleMaster && r <= RoleAsync
}

var (
	// ErrRoleUnavailable возвращается, когда роль кластера не настроена
	// для нужного шарда (или не настроена ни для одного шарда в WithRole).
	// Автоматического fallback на мастер нет.
	ErrRoleUnavailable = errors.New("pgxs: cluster role unavailable")
	// ErrInvalidRole возвращается для неизвестной роли кластера.
	ErrInvalidRole = errors.New("pgxs: invalid cluster role")
)

// Role возвращает роль кластера, к пулам которой привязано это представление *Client.
// Для корневого клиента это RoleMaster; для представления из WithRole — выбранная роль.
func (c *Client) Role() ClusterRole {
	return c.role
}

// WithRole возвращает неизменяемое role-bound представление клиента.
//
// Представление имеет тип *Client, разделяет с исходным клиентом конфигурацию,
// пулы, Observer и lifecycle, но все его операции (ResolveID/ResolveKey,
// ExecBucket/Query*, Begin*, RunBatch, Ping, Stats, массовые операции через
// BatchRunner) выполняют на выбранной роли кластера. Исходный клиент при этом
// продолжает работать на своей роли.
//
// Для RoleSync и RoleAsync роль должна быть настроена хотя бы для одного шарда;
// для RoleMaster проверка не выполняется, потому что мастер-пул обязателен при
// создании клиента. Если роль не настроена, возвращается ошибка с
// ErrRoleUnavailable; если роль неизвестна — с ErrInvalidRole. Автоматического
// fallback на мастер нет.
//
// Shutdown на любом представлении останавливает общий базовый клиент: после
// начала Shutdown операции всех представлений возвращают ErrClientClosed.
// WithRole можно вызывать повторно для получения представления с другой ролью.
func (c *Client) WithRole(role ClusterRole) (*Client, error) {
	if !role.valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRole, role)
	}
	if role != RoleMaster {
		configured := false
		if c.config != nil {
			for _, shard := range c.config.Shards {
				if shard.dsnResolve(role) != "" {
					configured = true
					break
				}
			}
		}
		if !configured {
			return nil, fmt.Errorf("%w: role %s is not configured for any shard", ErrRoleUnavailable, role)
		}
	}

	view := *c
	if view.lifecycle == nil {
		view.lifecycle = &clientLifecycle{}
	}
	view.role = role
	return &view, nil
}

// roleOf возвращает роль BatchRunner, если он её предоставляет.
// *Client (включая представления из WithRole) реализует Role();
// сторонние реализации BatchRunner считаются мастер-клиентом для обратной совместимости.
func roleOf(db BatchRunner) ClusterRole {
	if rp, ok := db.(interface{ Role() ClusterRole }); ok {
		if role := rp.Role(); role.valid() {
			return role
		}
	}
	return RoleMaster
}
