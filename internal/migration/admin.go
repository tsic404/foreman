package migration

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// maxAdminBody bounds one migration request body.
const maxAdminBody = 256 << 10

// AdminConfig is the migration management surface's configuration.
type AdminConfig struct {
	// Service is the surface behind the routes. Required.
	Service *Service
	// Authorize resolves the caller's deployment-wide credential. Required;
	// ok=false is refused as unauthenticated, wide=false as forbidden.
	Authorize func(*http.Request) (wide bool, ok bool)
	// Actor names the caller for the audit rows. Required.
	Actor func(*http.Request) string
}

// AdminHandler mounts the migration routes. They sit on the ops listener
// behind the same credential gate as every other /admin route; a
// workspace-bound credential may not import or switch a deployment.
type AdminHandler struct {
	cfg    AdminConfig
	routes http.Handler
}

// NewAdminHandler mounts the migration routes.
func NewAdminHandler(cfg AdminConfig) (*AdminHandler, error) {
	if cfg.Service == nil {
		return nil, errors.New("migration: an admin surface needs the service")
	}
	if cfg.Authorize == nil || cfg.Actor == nil {
		return nil, errors.New("migration: an admin surface needs an authorizer and an actor resolver")
	}
	handler := &AdminHandler{cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /admin/migration/imports", handler.importDraft)
	mux.HandleFunc("GET /admin/migration/imports", handler.list)
	mux.HandleFunc("GET /admin/migration/imports/{importID}", handler.get)
	mux.HandleFunc("POST /admin/migration/imports/{importID}/cutover", handler.cutover)
	mux.HandleFunc("POST /admin/migration/imports/{importID}/rollback", handler.rollback)
	mux.HandleFunc("GET /admin/migration/claims", handler.claims)
	mux.HandleFunc("POST /admin/migration/claims/resume", handler.resume)
	handler.routes = mux
	return handler, nil
}

// ServeHTTP answers one migration request.
func (h *AdminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.routes.ServeHTTP(w, r)
}

// authorize admits only the deployment-wide credential: an import and a
// cutover are deployment acts, never workspace-scoped reads.
func (h *AdminHandler) authorize(w http.ResponseWriter, r *http.Request) bool {
	wide, ok := h.cfg.Authorize(r)
	if !ok {
		writeAdminError(w, http.StatusUnauthorized, "unauthorized")
		return false
	}
	if !wide {
		writeAdminError(w, http.StatusForbidden, "deployment credential required")
		return false
	}
	return true
}

func (h *AdminHandler) importDraft(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	var inventory Inventory
	if err := decodeAdminBody(w, r, &inventory); err != nil {
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	}
	record, err := h.cfg.Service.Import(r.Context(), inventory, h.cfg.Actor(r))
	switch {
	case errors.Is(err, ErrEmptyInventory):
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, ErrUnmapped):
		writeAdminFailure(w, http.StatusUnprocessableEntity, err.Error(), record)
		return
	case err != nil:
		writeAdminError(w, http.StatusInternalServerError, "import failed")
		return
	}
	writeAdminJSON(w, http.StatusCreated, record)
}

func (h *AdminHandler) list(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	records, err := h.cfg.Service.List(r.Context())
	if err != nil {
		writeAdminError(w, http.StatusInternalServerError, "read imports")
		return
	}
	if records == nil {
		records = []Record{}
	}
	writeAdminJSON(w, http.StatusOK, records)
}

func (h *AdminHandler) get(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	record, ok, err := h.cfg.Service.Get(r.Context(), r.PathValue("importID"))
	switch {
	case err != nil:
		writeAdminError(w, http.StatusInternalServerError, "read import")
		return
	case !ok:
		writeAdminError(w, http.StatusNotFound, ErrNotFound.Error())
		return
	}
	writeAdminJSON(w, http.StatusOK, record)
}

func (h *AdminHandler) cutover(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	var opts CutoverOptions
	if err := decodeAdminBody(w, r, &opts); err != nil && !errors.Is(err, errEmptyBody) {
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	}
	record, err := h.cfg.Service.Cutover(r.Context(), r.PathValue("importID"), h.cfg.Actor(r), opts)
	switch {
	case errors.Is(err, ErrNotFound):
		writeAdminError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, ErrInvalidDrainTimeout):
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, ErrCutoverRunning), errors.Is(err, ErrNotReady), errors.Is(err, ErrMultiInstance):
		writeAdminFailure(w, http.StatusConflict, err.Error(), record)
		return
	case errors.Is(err, ErrDrainTimeout), errors.Is(err, ErrVerificationFailed):
		// The switch failed and was rolled back; the body carries every check
		// and the fact that new dispatch stays paused.
		writeAdminFailure(w, http.StatusUnprocessableEntity, err.Error(), record)
		return
	case err != nil:
		writeAdminError(w, http.StatusInternalServerError, "cutover failed")
		return
	}
	writeAdminJSON(w, http.StatusOK, record)
}

func (h *AdminHandler) rollback(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	record, err := h.cfg.Service.Rollback(r.Context(), r.PathValue("importID"), h.cfg.Actor(r))
	switch {
	case errors.Is(err, ErrNotFound):
		writeAdminError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, ErrCutoverRunning), errors.Is(err, ErrNotActive):
		writeAdminFailure(w, http.StatusConflict, err.Error(), record)
		return
	case err != nil:
		writeAdminError(w, http.StatusInternalServerError, "rollback failed")
		return
	}
	writeAdminJSON(w, http.StatusOK, record)
}

func (h *AdminHandler) claims(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	writeAdminJSON(w, http.StatusOK, h.cfg.Service.Claims())
}

func (h *AdminHandler) resume(w http.ResponseWriter, r *http.Request) {
	if !h.authorize(w, r) {
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if err := decodeAdminBody(w, r, &body); err != nil {
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	}
	view, err := h.cfg.Service.Resume(r.Context(), h.cfg.Actor(r), body.Reason)
	switch {
	case errors.Is(err, ErrReasonRequired):
		writeAdminError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, ErrCutoverRunning):
		// A resume during an in-flight cutover is refused, not a server
		// failure: the owner's pause and drain must not be interrupted.
		writeAdminError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, ErrClaimsRunning):
		writeAdminJSON(w, http.StatusConflict, view)
		return
	case err != nil:
		writeAdminError(w, http.StatusInternalServerError, "resume failed")
		return
	}
	writeAdminJSON(w, http.StatusOK, view)
}

// failureBody is the refusal shape. It carries the draft so a caller sees the
// failing checks (or the unmapped reasons) without a second read.
type failureBody struct {
	Error string `json:"error"`
	Draft Record `json:"draft"`
}

func writeAdminFailure(w http.ResponseWriter, status int, message string, record Record) {
	writeAdminJSON(w, status, failureBody{Error: message, Draft: record})
}

// errEmptyBody lets the cutover accept no body at all: every field has a
// default, and an operator switching a deployment should not have to send {}.
var errEmptyBody = errors.New("empty body")

// decodeAdminBody reads one bounded JSON body and refuses unknown fields, so
// a misspelled key is an error rather than a silently ignored setting. An
// Item's own unknown keys are captured for classification instead.
func decodeAdminBody(w http.ResponseWriter, r *http.Request, out any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxAdminBody))
	if err != nil {
		return errors.New("request body could not be read")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return errEmptyBody
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return errors.New("request body is not the expected JSON")
	}
	return nil
}

func writeAdminJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeAdminError(w http.ResponseWriter, status int, message string) {
	writeAdminJSON(w, status, map[string]string{"error": message})
}
