package pgxs

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// ErrorKind — категория ошибки для принятия решения о retry, логирования и
// метрик. Это не конкретный Go-тип ошибки и не SQLSTATE-класс PostgreSQL.
//
// Библиотека по-прежнему не выполняет retry автоматически: классификация лишь
// помогает вызывающему коду безопасно решить, что делать с ошибкой.
type ErrorKind int

const (
	// ErrorKindNone — ошибки нет (nil). Используется только как результат
	// ClassifyError(nil), самостоятельного значения для ошибки не имеет.
	ErrorKindNone ErrorKind = iota

	// ErrorKindRetryable — временная ошибка, которую можно повторить с
	// backoff и новым контекстом: сериализация, deadlock, временная
	// недоступность шарда, перегрузка пула соединений и т.п.
	//
	// Важно: для неидемпотентных операций даже retryable-ошибка может
	// привести к повторному выполнению уже применённого изменения, если
	// ошибка произошла после отправки запроса. Если операция идемпотентна
	// (например, INSERT ... ON CONFLICT), повтор безопасен.
	ErrorKindRetryable

	// ErrorKindAmbiguous — исход операции неизвестен: запрос мог быть
	// отправлен и выполнен на сервере, но ответ не получен (например,
	// 40003 statement_completion_unknown или обрыв соединения без
	// pgconn.SafeToRetry). Повторять такую операцию можно только если она
	// идемпотентна.
	ErrorKindAmbiguous

	// ErrorKindPermanent — детерминированная ошибка данных, ограничений,
	// синтаксиса, прав доступа или конфигурации. Повтор не поможет.
	ErrorKindPermanent

	// ErrorKindCanceled — операция отменена вызывающим кодом или клиент
	// закрывается (ErrClientClosed). Повторять с тем же контекстом/клиентом
	// нельзя; для ErrClientClosed нужен новый клиент.
	ErrorKindCanceled

	// ErrorKindTimeout — истёк дедлайн контекста или сработал timeout на
	// стороне pgx/PostgreSQL (включая 57014 query_canceled). Решение о
	// повторе принимает вызывающий код; для повтора нужен новый контекст
	// с бюджетом времени.
	//
	// 57014 может означать как отмену запроса вызывающим кодом, так и
	// statement_timeout; поэтому по умолчанию он не считается retryable.
	ErrorKindTimeout

	// ErrorKindUnknown — ошибка не распознана. По умолчанию такие ошибки
	// повторять не рекомендуется, пока вызывающий код явно не решит иначе.
	ErrorKindUnknown
)

// String возвращает строковое представление категории для логов и метрик.
func (k ErrorKind) String() string {
	switch k {
	case ErrorKindNone:
		return "none"
	case ErrorKindRetryable:
		return "retryable"
	case ErrorKindAmbiguous:
		return "ambiguous"
	case ErrorKindPermanent:
		return "permanent"
	case ErrorKindCanceled:
		return "canceled"
	case ErrorKindTimeout:
		return "timeout"
	case ErrorKindUnknown:
		return "unknown"
	default:
		return "unknown"
	}
}

// ClassifyError определяет категорию ошибки.
//
// Функция обходит всю цепочку обёрток и все ветки errors.Join (в том числе
// вложенные), чтобы не потерять причину из мультишардовой ошибки. Для
// составной ошибки возвращается наиболее консервативная категория:
//
//	Permanent > Canceled > Ambiguous > Timeout > Unknown > Retryable
//
// Это значит, что если среди причин есть хотя бы одна Permanent, результат
// будет Permanent; если есть неизвестная причина рядом с Retryable — Unknown
// (безопаснее не повторять). Если все причины Retryable — результат Retryable.
//
// Для ошибок, обёрнутых в fmt.Errorf("%w", ...), категория берётся из
// внутренней причины. Если внешняя обёртка явно реализует SafeToRetry() bool
// и возвращает true (запрос точно не отправлялся на сервер), это учитывается
// как Retryable, даже если нижележащая системная ошибка не распознана.
func ClassifyError(err error) ErrorKind {
	if err == nil {
		return ErrorKindNone
	}
	return classifyErrorTree(err)
}

// IsRetryable сообщает, можно ли безопасно повторить операцию по мнению
// классификатора. Возвращает true только для ErrorKindRetryable: смешанные,
// неоднозначные, отменённые, timeout- и постоянные ошибки дают false.
//
// IsRetryable не проверяет идемпотентность операции и не знает, был ли
// запрос уже выполнен. Для ErrorKindAmbiguous вызывающий код должен сам
// убедиться, что повтор не создаст дубликат.
func IsRetryable(err error) bool {
	return ClassifyError(err) == ErrorKindRetryable
}

// SQLState возвращает SQLSTATE первой найденной ошибки PostgreSQL в цепочке
// или объединённой ошибке. Если ошибки PostgreSQL нет, возвращает пустую
// строку.
//
// Для мультишардовой ошибки с несколькими SQLSTATE-ошибками функция вернёт
// первый найденный код; для разбора по шардам используйте MultiShardError.Shards()
// или BatchResults.
func SQLState(err error) string {
	if err == nil {
		return ""
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}

	// Поддерживаем также пользовательские ошибки, реализующие SQLState() string:
	// это позволяет классифицировать обёртки над ошибками PostgreSQL.
	var stateErr interface{ SQLState() string }
	if errors.As(err, &stateErr) {
		return stateErr.SQLState()
	}

	return ""
}

// classifyErrorTree рекурсивно классифицирует узел дерева ошибок.
func classifyErrorTree(err error) ErrorKind {
	own := ownErrorKind(err)
	children := unwrapErrorChildren(err)

	if len(children) == 0 {
		if own != ErrorKindNone {
			return own
		}
		return ErrorKindUnknown
	}

	if len(children) == 1 {
		childKind := classifyErrorTree(children[0])
		if own == ErrorKindNone {
			return childKind
		}
		// SafeToRetry на обёртке может говорить, что запрос не отправлялся,
		// даже если внутренняя системная ошибка нам незнакома. В этом случае
		// доверяем явной гарантии обёртки.
		if childKind == ErrorKindUnknown {
			return own
		}
		return combineErrorKinds(own, childKind)
	}

	// errors.Join и ошибки с несколькими Unwrap: классифицируем каждую ветку
	// независимо и объединяем консервативно.
	kind := ErrorKindNone
	for _, child := range children {
		childKind := classifyErrorTree(child)
		kind = combineErrorKinds(kind, childKind)
	}
	if own != ErrorKindNone {
		if kind == ErrorKindUnknown {
			return own
		}
		kind = combineErrorKinds(own, kind)
	}
	return kind
}

// ownErrorKind определяет категорию только самого узла, без обхода вложенных
// ошибок. Это важно, чтобы ошибки из разных ветвей errors.Join не смешивались
// через errors.As.
//
//nolint:errorlint // функция намеренно проверяет только сам узел, обход делает classifyErrorTree
func ownErrorKind(err error) ErrorKind {
	switch err {
	case ErrClientClosed, context.Canceled:
		return ErrorKindCanceled
	case context.DeadlineExceeded:
		return ErrorKindTimeout
	}

	if pgErr, ok := err.(*pgconn.PgError); ok {
		return classifySQLState(pgErr.Code)
	}
	if _, ok := err.(*pgconn.ConnectError); ok {
		// Соединение не было установлено, поэтому запрос точно не выполнялся.
		// Если внутри ConnectError лежит постоянная ошибка (например, 28P01),
		// она будет учтена при обходе дочерней ошибки и получит приоритет.
		return ErrorKindRetryable
	}
	if _, ok := err.(*pgconn.ParseConfigError); ok {
		return ErrorKindPermanent
	}

	// Сетевые таймауты (net.Error с Timeout() == true), включая ошибки
	// dial/read/write. Для повтора нужен новый контекст/дедлайн.
	if timeoutErr, ok := err.(interface{ Timeout() bool }); ok && timeoutErr.Timeout() {
		return ErrorKindTimeout
	}

	// pgconn.SafeToRetry гарантирует, что данные не были отправлены на сервер.
	if safeErr, ok := err.(interface{ SafeToRetry() bool }); ok && safeErr.SafeToRetry() {
		return ErrorKindRetryable
	}

	// Поддерживаем пользовательские ошибки с SQLState(), чтобы их можно было
	// классифицировать без приведения к *pgconn.PgError.
	if stateErr, ok := err.(interface{ SQLState() string }); ok {
		return classifySQLState(stateErr.SQLState())
	}

	return ErrorKindNone
}

// classifySQLState классифицирует ошибку PostgreSQL по SQLSTATE.
//
// Список намеренно консервативный: по умолчанию всё, что не распознано,
// считается Unknown (не retryable). Явно retryable считаются только
// транзакционные конфликты и временная недоступность/перегрузка:
//
//	40001 serialization_failure      — повторить всю транзакцию
//	40P01 deadlock_detected          — повторить всю транзакцию
//	55P03 lock_not_available         — повторить с backoff (зависит от политики)
//	57P01 admin_shutdown             — сервер завершает работу
//	57P02 crash_shutdown             — сервер аварийно завершился
//	57P03 cannot_connect_now         — сервер ещё не готов принимать запросы
//	53300 too_many_connections       — перегрузка пула соединений
//
// 40003 statement_completion_unknown — исход неизвестен (Ambiguous).
// 57014 query_canceled — timeout/отмена (Timeout; по умолчанию не retryable).
//
// Классы 22 (data), 23 (integrity), 25 (invalid transaction state),
// 28 (auth), 3F (invalid schema), 42 (syntax/access), 58 (system),
// P0 (PL/pgSQL), XX (internal) считаются постоянными.
func classifySQLState(code string) ErrorKind {
	switch code {
	case "40001", "40P01", "55P03", "57P01", "57P02", "57P03", "53300":
		return ErrorKindRetryable
	case "40003":
		return ErrorKindAmbiguous
	case "57014":
		return ErrorKindTimeout
	}

	if len(code) < 2 {
		return ErrorKindUnknown
	}

	switch code[:2] {
	case "08":
		// Connection exception: соединение с сервером нарушено, исход
		// операции может быть неизвестен. Повторять только идемпотентное,
		// если ниже в цепочке нет явной гарантии SafeToRetry.
		return ErrorKindAmbiguous
	case "22", "23", "25", "28", "3F", "42", "58", "P0", "XX":
		return ErrorKindPermanent
	default:
		return ErrorKindUnknown
	}
}

// unwrapErrorChildren возвращает непосредственные дочерние ошибки узла.
// Поддерживаются как стандартные обёртки с Unwrap() error, так и
// мультиошибки с Unwrap() []error (fmt.Errorf с несколькими %w,
// errors.Join).
func unwrapErrorChildren(err error) []error {
	if err == nil {
		return nil
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		return multi.Unwrap()
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		if child := single.Unwrap(); child != nil {
			return []error{child}
		}
	}
	return nil
}

// combineErrorKinds объединяет категории нескольких причин, выбирая наиболее
// консервативную. Порядок важен: Permanent важнее Canceled, Canceled важнее
// Ambiguous, Ambiguous важнее Timeout, Timeout важнее Unknown, а Unknown
// важнее Retryable — если среди причин есть нераспознанная ошибка, безопаснее
// не считать всю операцию retryable.
func combineErrorKinds(a, b ErrorKind) ErrorKind {
	if errorKindPriority(b) > errorKindPriority(a) {
		return b
	}
	return a
}

// errorKindPriority задаёт приоритет категорий при объединении: чем больше
// значение, тем консервативнее категория. Неизвестные значения приравниваются
// к ErrorKindUnknown.
func errorKindPriority(k ErrorKind) int {
	switch k {
	case ErrorKindNone:
		return 0
	case ErrorKindRetryable:
		return 1
	case ErrorKindUnknown:
		return 2
	case ErrorKindTimeout:
		return 3
	case ErrorKindAmbiguous:
		return 4
	case ErrorKindCanceled:
		return 5
	case ErrorKindPermanent:
		return 6
	default:
		return 2
	}
}
