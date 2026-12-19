package kvservice

import (
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
)

// readRequestJSON читает JSON-тело запроса: тип содержимого обязан быть
// application/json, тело декодируется в target, неизвестные поля в теле
// вызывают ошибку.
func readRequestJSON(req *http.Request, target any) error {
	contentType := req.Header.Get("Content-Type")
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return err
	}
	if mediaType != "application/json" {
		return fmt.Errorf("expect application/json Content-Type, got %s", mediaType)
	}

	dec := json.NewDecoder(req.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(target)
}

// renderJSON сериализует значение v в JSON и записывает его в HTTP-ответ
// w с типом содержимого application/json; ошибка сериализации
// возвращается ответом 500.
func renderJSON(w http.ResponseWriter, v any) {
	js, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(js)
}
