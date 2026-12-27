package pgxs

import (
	"errors"
	"strconv"
)

// BucketPattern — плейсхолдер имени схемы бакета в SQL-запросах.
const BucketPattern = "{schema}"

// BucketID — номер бакета (схемы).
type BucketID uint

// MaxBucketID — максимальное количество бакетов в кластере.
type MaxBucketID uint

// String возвращает строковое представление BucketID.
func (b BucketID) String() string {
	return strconv.Itoa(int(b))
}

// Greater сообщает, что MaxBucketID строго больше значения BucketID.
func (m MaxBucketID) Greater(id BucketID) bool {
	return uint(m) > uint(id)
}

// GreaterOrEqual сообщает, что MaxBucketID больше или равно значению BucketID.
func (m MaxBucketID) GreaterOrEqual(id BucketID) bool {
	return uint(m) >= uint(id)
}

// Less сообщает, что MaxBucketID строго меньше значения BucketID.
func (m MaxBucketID) Less(id BucketID) bool {
	return uint(m) < uint(id)
}

// LessOrEqual сообщает, что MaxBucketID меньше или равно значению BucketID.
func (m MaxBucketID) LessOrEqual(id BucketID) bool {
	return uint(m) <= uint(id)
}

// Validate проверяет, что BucketID находится в допустимом диапазоне [0, max).
func (b BucketID) Validate(max MaxBucketID) error {
	if uint(b) >= uint(max) {
		return errors.New("bucket BucketID out of range")
	}
	return nil
}

// Int возвращает BucketID как int (для совместимости с существующим кодом).
func (b BucketID) Int() int {
	return int(b)
}

// Int32 возвращает BucketID как int32 (для совместимости с существующим кодом).
func (b BucketID) Int32() int32 {
	return int32(b)
}

// Int64 возвращает BucketID как int64 (для совместимости с существующим кодом).
func (b BucketID) Int64() int64 {
	return int64(b)
}

// Uint возвращает BucketID как uint.
func (b BucketID) Uint() uint {
	return uint(b)
}

// FromInt создаёт BucketID из int с проверкой диапазона.
func FromInt(id int, max MaxBucketID) (BucketID, error) {
	if id < 0 {
		return 0, errors.New("bucket BucketID must be non-negative")
	}
	b := BucketID(id)
	if err := b.Validate(max); err != nil {
		return 0, err
	}
	return b, nil
}

// Uint возвращает MaxBucketID как uint.
func (b MaxBucketID) Uint() uint {
	return uint(b)
}
