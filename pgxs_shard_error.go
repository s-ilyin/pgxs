package pgxs

import (
	"fmt"
	"sort"
	"strings"
)

// ShardError — ошибка выполнения операции на одном шарде.
//
// Shard — имя шарда, Role — роль кластера (для RoleMaster, включая нулевое
// значение, роль не добавляется в текст ошибки), Err — исходная ошибка
// операции (может быть обёрнута через fmt.Errorf("%w", ...)). Ошибка
// поддерживает errors.Is и errors.As для Err через Unwrap.
type ShardError struct {
	Shard string      // имя шарда
	Role  ClusterRole // роль кластера, на которой выполнялась операция
	Err   error       // исходная ошибка операции
}

// Error возвращает ошибку в формате "shard <имя>: <ошибка>" для RoleMaster
// и "shard <имя> (<роль>): <ошибка>" для реплик. Для nil-получателя
// возвращает "<nil>", а при пустом Shard — только текст Err.
func (e *ShardError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Shard == "" {
		return fmt.Sprintf("%v", e.Err)
	}
	if e.Role == RoleMaster {
		return fmt.Sprintf("shard %s: %v", e.Shard, e.Err)
	}
	return fmt.Sprintf("shard %s (%s): %v", e.Shard, e.Role, e.Err)
}

// Unwrap возвращает исходную ошибку шарда.
func (e *ShardError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// MultiShardError — ошибка нескольких шардов, например результата Query,
// ForEachRow, Ping или BatchResults.Err.
//
// Каждый упавший шард представлен отдельным *ShardError. Errs сортируется
// по имени шарда, а при совпадении имени — по роли и тексту ошибки, поэтому
// текст ошибки детерминирован и не зависит от порядка обхода map или
// завершения горутин. Ошибка поддерживает errors.Is и errors.As по всем
// шардам через Unwrap() []error; для доступа к ошибкам по имени шарда
// используйте Shards.
//
// ClassifyError обходит все шарды и возвращает наиболее консервативную
// категорию. Если нужно повторить только часть шардов, разбирайте ошибки
// пошардово через Shards или Errs.
type MultiShardError struct {
	Errs []*ShardError // ошибки упавших шардов
}

// Error возвращает ошибки шардов через перевод строки в порядке имён шардов.
func (e *MultiShardError) Error() string {
	if e == nil {
		return "<nil>"
	}
	errs := e.sortedErrs()
	if len(errs) == 0 {
		return ""
	}

	var b strings.Builder
	for i, shardErr := range errs {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(shardErr.Error())
	}
	return b.String()
}

// Unwrap возвращает ошибки шардов для errors.Is и errors.As.
func (e *MultiShardError) Unwrap() []error {
	errs := e.sortedErrs()
	if len(errs) == 0 {
		return nil
	}

	out := make([]error, len(errs))
	for i, shardErr := range errs {
		out[i] = shardErr
	}
	return out
}

// Shards возвращает копию map "имя шарда -> исходная ошибка шарда".
// Успешные шарды в map не попадают. Изменение возвращённой map не влияет
// на MultiShardError.
func (e *MultiShardError) Shards() map[string]error {
	if e == nil {
		return nil
	}
	errs := e.sortedErrs()
	out := make(map[string]error, len(errs))
	for _, shardErr := range errs {
		out[shardErr.Shard] = shardErr.Err
	}
	return out
}

// sortedErrs возвращает копию Errs без nil-элементов, отсортированную по
// имени шарда, затем по роли и тексту ошибки. Копия нужна, чтобы методы
// MultiShardError не зависели от изменений экспортированного поля Errs
// после возврата ошибки.
func (e *MultiShardError) sortedErrs() []*ShardError {
	if e == nil {
		return nil
	}
	errs := make([]*ShardError, 0, len(e.Errs))
	for _, shardErr := range e.Errs {
		if shardErr == nil || shardErr.Err == nil {
			continue
		}
		errs = append(errs, shardErr)
	}
	sort.Slice(errs, func(i, j int) bool {
		if errs[i].Shard != errs[j].Shard {
			return errs[i].Shard < errs[j].Shard
		}
		if errs[i].Role != errs[j].Role {
			return errs[i].Role < errs[j].Role
		}
		return errs[i].Err.Error() < errs[j].Err.Error()
	})
	return errs
}

// newShardErrorForRole создаёт ShardError с ролью, пропуская nil-ошибку.
func newShardErrorForRole(shard string, role ClusterRole, err error) *ShardError {
	if err == nil {
		return nil
	}
	return &ShardError{Shard: shard, Role: role, Err: err}
}

// newMultiShardError создаёт *MultiShardError с отсортированными ошибками.
// Если ошибок нет, возвращает nil именно как error, чтобы не получить
// non-nil интерфейс с typed nil внутри.
func newMultiShardError(errs []*ShardError) error {
	sorted := (&MultiShardError{Errs: errs}).sortedErrs()
	if len(sorted) == 0 {
		return nil
	}
	return &MultiShardError{Errs: sorted}
}
