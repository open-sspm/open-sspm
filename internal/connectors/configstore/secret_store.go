package configstore

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

const (
	ConnectorSecretVersionAES256GCM int16 = 1
	connectorSecretNonceSize        int   = 12
)

const (
	secretNameToken              = "token"
	secretNameAPIKey             = "api_key"
	secretNameAppKey             = "app_key"
	secretNameEventHookSecret    = "event_hook_secret"
	secretNameEventBridgeSecret  = "eventbridge_secret"
	secretNameClientSecret       = "client_secret"
	secretNameServiceAccountJSON = "service_account_json"
	secretNameSecretAccessKey    = "secret_access_key"
	secretNameSessionToken       = "session_token"
	secretNameAppRoleSecretID    = "approle_secret_id"
)

var ErrConnectorSecretKeyRequired = errors.New("connector secret key is required")

type SecretValues map[string]string

type ResolvedConnectorConfig struct {
	Row            gen.ConnectorConfig
	PublicConfig   []byte
	ResolvedConfig []byte
	SecretValues   SecretValues
}

type SecretCipher struct {
	key []byte
	gcm cipher.AEAD
}

type Store struct {
	pool   *pgxpool.Pool
	q      *gen.Queries
	cipher *SecretCipher
}

func NewSecretCipher(key []byte) (*SecretCipher, error) {
	if len(key) == 0 {
		return nil, nil
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("connector secret key must be 32 bytes, got %d", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create connector secret cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create connector secret gcm: %w", err)
	}
	return &SecretCipher{
		key: append([]byte(nil), key...),
		gcm: gcm,
	}, nil
}

func (c *SecretCipher) Encrypt(kind, secretName, plaintext string) ([]byte, []byte, int16, error) {
	if c == nil {
		return nil, nil, 0, connectorSecretKeyRequiredError()
	}
	nonce := make([]byte, connectorSecretNonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, 0, fmt.Errorf("generate connector secret nonce: %w", err)
	}
	ciphertext := c.gcm.Seal(nil, nonce, []byte(plaintext), secretAAD(kind, secretName))
	return ciphertext, nonce, ConnectorSecretVersionAES256GCM, nil
}

func (c *SecretCipher) Decrypt(kind, secretName string, ciphertext, nonce []byte, version int16) (string, error) {
	if c == nil {
		return "", connectorSecretKeyRequiredError()
	}
	if version != ConnectorSecretVersionAES256GCM {
		return "", fmt.Errorf("unsupported connector secret version %d", version)
	}
	plaintext, err := c.gcm.Open(nil, nonce, ciphertext, secretAAD(kind, secretName))
	if err != nil {
		return "", fmt.Errorf("decrypt connector secret %s.%s: %w", strings.TrimSpace(kind), strings.TrimSpace(secretName), err)
	}
	return strings.TrimSpace(string(plaintext)), nil
}

func NewStore(pool *pgxpool.Pool, q *gen.Queries, key []byte) *Store {
	c, _ := NewSecretCipher(key)
	return &Store{
		pool:   pool,
		q:      q,
		cipher: c,
	}
}

func NewStoreWithCipher(pool *pgxpool.Pool, q *gen.Queries, c *SecretCipher) *Store {
	return &Store{
		pool:   pool,
		q:      q,
		cipher: c,
	}
}

func (s *Store) HasKey() bool {
	return s != nil && s.cipher != nil
}

func (s *Store) Bootstrap(ctx context.Context) error {
	if s == nil || s.pool == nil || s.q == nil {
		return errors.New("connector config store is not configured")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	qtx := s.q.WithTx(tx)
	rows, err := qtx.ListConnectorConfigsForUpdate(ctx)
	if err != nil {
		return err
	}
	secretRows, err := qtx.ListConnectorSecrets(ctx)
	if err != nil {
		return err
	}
	secretsByKind := groupConnectorSecretsByKind(secretRows)

	type pendingUpdate struct {
		kind         string
		publicRaw    []byte
		secretValues SecretValues
	}
	updates := make([]pendingUpdate, 0, len(rows))
	hasEncryptedSecrets := len(secretRows) > 0
	hasInlineSecrets := false

	for _, row := range rows {
		publicRaw, inlineSecrets, err := SplitRawConfig(row.Kind, row.Config)
		if err != nil {
			return err
		}
		if len(inlineSecrets) == 0 {
			continue
		}
		hasInlineSecrets = true

		storedSecrets, err := s.decryptConnectorSecretRows(row.Kind, secretsByKind[normalizeKind(row.Kind)])
		if err != nil {
			return err
		}
		updates = append(updates, pendingUpdate{
			kind:         row.Kind,
			publicRaw:    publicRaw,
			secretValues: mergeSecretValues(inlineSecrets, storedSecrets),
		})
	}

	if !s.HasKey() {
		if hasEncryptedSecrets || hasInlineSecrets {
			return connectorSecretKeyRequiredError()
		}
		return tx.Commit(ctx)
	}

	for _, update := range updates {
		if _, err := qtx.UpdateConnectorConfig(ctx, gen.UpdateConnectorConfigParams{
			Kind:   update.kind,
			Config: update.publicRaw,
		}); err != nil {
			return err
		}
		if err := s.replaceConnectorSecrets(ctx, qtx, update.kind, update.secretValues); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (s *Store) ListConnectorConfigsWithSecretRows(ctx context.Context) ([]gen.ConnectorConfig, map[string][]gen.ConnectorSecret, error) {
	if s == nil || s.q == nil {
		return nil, nil, errors.New("connector config store is not configured")
	}
	joined, err := s.q.ListConnectorConfigsWithSecrets(ctx)
	if err != nil {
		return nil, nil, err
	}
	rows := make([]gen.ConnectorConfig, 0, len(joined))
	secretsByKind := make(map[string][]gen.ConnectorSecret, len(joined))
	seenKind := make(map[string]struct{}, len(joined))
	for _, r := range joined {
		kindKey := normalizeKind(r.Kind)
		if _, ok := seenKind[kindKey]; !ok {
			seenKind[kindKey] = struct{}{}
			rows = append(rows, gen.ConnectorConfig{
				Kind:      r.Kind,
				Enabled:   r.Enabled,
				Config:    r.Config,
				CreatedAt: r.CreatedAt,
				UpdatedAt: r.UpdatedAt,
			})
		}
		if r.SecretName != "" {
			secretsByKind[kindKey] = append(secretsByKind[kindKey], gen.ConnectorSecret{
				Kind:       r.Kind,
				SecretName: r.SecretName,
				Ciphertext: r.Ciphertext,
				Nonce:      r.Nonce,
				Version:    r.SecretVersion,
				CreatedAt:  r.SecretCreatedAt,
				UpdatedAt:  r.SecretUpdatedAt,
			})
		}
	}
	return rows, secretsByKind, nil
}

func (s *Store) GetResolvedConnectorConfig(ctx context.Context, kind string) (ResolvedConnectorConfig, error) {
	if s == nil || s.q == nil {
		return ResolvedConnectorConfig{}, errors.New("connector config store is not configured")
	}
	row, err := s.q.GetConnectorConfig(ctx, kind)
	if err != nil {
		return ResolvedConnectorConfig{}, err
	}
	return s.ResolveConnectorConfigRow(ctx, row)
}

func (s *Store) ResolveConnectorConfigRow(ctx context.Context, row gen.ConnectorConfig) (ResolvedConnectorConfig, error) {
	if s == nil || s.q == nil {
		return ResolvedConnectorConfig{}, errors.New("connector config store is not configured")
	}
	secretRows, err := s.q.ListConnectorSecretsByKind(ctx, row.Kind)
	if err != nil {
		return ResolvedConnectorConfig{}, err
	}
	return s.ResolveConnectorConfigRowWithSecretRows(row, secretRows)
}

func (s *Store) ResolveConnectorConfigRowWithSecretRows(row gen.ConnectorConfig, secretRows []gen.ConnectorSecret) (ResolvedConnectorConfig, error) {
	if s == nil {
		return ResolvedConnectorConfig{}, errors.New("connector config store is not configured")
	}
	return s.resolveRow(row, secretRows)
}

// ResolveTypedConfigRowWithSecretRows decodes a built-in connector config row
// and overlays its decrypted secrets in a single JSON pass without intermediate
// marshal/unmarshal round-trips. It returns handled=false for unknown kinds.
func (s *Store) ResolveTypedConfigRowWithSecretRows(row gen.ConnectorConfig, secretRows []gen.ConnectorSecret) (any, bool, error) {
	if s == nil {
		return nil, false, errors.New("connector config store is not configured")
	}
	kind := normalizeKind(row.Kind)
	if !IsKnownKind(kind) {
		return nil, false, nil
	}
	cfg, err := decodeTypedConfig(kind, row.Config)
	if err != nil {
		return nil, true, err
	}
	publicCfg, inlineSecrets, err := SplitConfig(kind, cfg)
	if err != nil {
		return nil, true, err
	}
	storedSecrets, err := s.decryptConnectorSecretRows(row.Kind, secretRows)
	if err != nil {
		return nil, true, err
	}
	effectiveSecrets := mergeSecretValues(inlineSecrets, storedSecrets)
	if !s.HasKey() && len(effectiveSecrets) > 0 {
		return nil, true, connectorSecretKeyRequiredError()
	}
	resolved, err := applySecretsToTypedConfig(kind, publicCfg, effectiveSecrets)
	return resolved, true, err
}

func IsKnownKind(kind string) bool {
	switch normalizeKind(kind) {
	case KindOkta, KindGitHub, KindDatadog, KindAWSIdentityCenter, KindEntra, KindGoogleWorkspace, KindVault:
		return true
	default:
		return false
	}
}

func applySecretsToTypedConfig(kind string, publicCfg any, secretValues SecretValues) (any, error) {
	switch normalizeKind(kind) {
	case KindOkta:
		cfg := publicCfg.(OktaConfig)
		cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
		cfg.EventHookSecret = strings.TrimSpace(secretValues[secretNameEventHookSecret])
		cfg.EventBridgeSecret = strings.TrimSpace(secretValues[secretNameEventBridgeSecret])
		return cfg.Normalized(), nil
	case KindGitHub:
		cfg := publicCfg.(GitHubConfig)
		cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
		return cfg.Normalized(), nil
	case KindDatadog:
		cfg := publicCfg.(DatadogConfig)
		cfg.APIKey = strings.TrimSpace(secretValues[secretNameAPIKey])
		cfg.AppKey = strings.TrimSpace(secretValues[secretNameAppKey])
		return cfg.Normalized(), nil
	case KindAWSIdentityCenter:
		cfg := publicCfg.(AWSIdentityCenterConfig).Normalized()
		if cfg.AuthType == AWSIdentityCenterAuthTypeAccessKey {
			cfg.SecretAccessKey = strings.TrimSpace(secretValues[secretNameSecretAccessKey])
			cfg.SessionToken = strings.TrimSpace(secretValues[secretNameSessionToken])
		}
		return cfg.Normalized(), nil
	case KindEntra:
		cfg := publicCfg.(EntraConfig)
		cfg.ClientSecret = strings.TrimSpace(secretValues[secretNameClientSecret])
		return cfg.Normalized(), nil
	case KindGoogleWorkspace:
		cfg := publicCfg.(GoogleWorkspaceConfig).Normalized()
		if cfg.AuthType == GoogleWorkspaceAuthTypeServiceAccountJSON {
			cfg.ServiceAccountJSON = strings.TrimSpace(secretValues[secretNameServiceAccountJSON])
		}
		return cfg.Normalized(), nil
	case KindVault:
		cfg := publicCfg.(VaultConfig).Normalized()
		switch cfg.AuthType {
		case VaultAuthTypeToken:
			cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
			cfg.AppRoleSecretID = ""
		case VaultAuthTypeAppRole:
			cfg.Token = ""
			cfg.AppRoleSecretID = strings.TrimSpace(secretValues[secretNameAppRoleSecretID])
		}
		return cfg.Normalized(), nil
	default:
		return nil, fmt.Errorf("unknown connector kind %q", kind)
	}
}

func (s *Store) SaveConnectorConfigTx(ctx context.Context, qtx *gen.Queries, kind string, cfg any) error {
	if s == nil || qtx == nil {
		return errors.New("connector config store is not configured")
	}
	publicCfg, secretValues, err := SplitConfig(kind, cfg)
	if err != nil {
		return err
	}
	publicRaw, err := EncodeConfig(publicCfg)
	if err != nil {
		return err
	}
	if len(secretValues) > 0 && !s.HasKey() {
		return connectorSecretKeyRequiredError()
	}
	if _, err := qtx.UpdateConnectorConfig(ctx, gen.UpdateConnectorConfigParams{
		Kind:   kind,
		Config: publicRaw,
	}); err != nil {
		return err
	}
	return s.replaceConnectorSecrets(ctx, qtx, kind, secretValues)
}

func (s *Store) resolveRow(row gen.ConnectorConfig, secretRows []gen.ConnectorSecret) (ResolvedConnectorConfig, error) {
	publicRaw, inlineSecrets, err := SplitRawConfig(row.Kind, row.Config)
	if err != nil {
		return ResolvedConnectorConfig{}, err
	}
	storedSecrets, err := s.decryptConnectorSecretRows(row.Kind, secretRows)
	if err != nil {
		return ResolvedConnectorConfig{}, err
	}
	effectiveSecrets := mergeSecretValues(inlineSecrets, storedSecrets)
	if !s.HasKey() && len(effectiveSecrets) > 0 {
		return ResolvedConnectorConfig{}, connectorSecretKeyRequiredError()
	}
	resolvedRaw, err := ResolveConfig(row.Kind, publicRaw, effectiveSecrets)
	if err != nil {
		return ResolvedConnectorConfig{}, err
	}
	return ResolvedConnectorConfig{
		Row:            row,
		PublicConfig:   publicRaw,
		ResolvedConfig: resolvedRaw,
		SecretValues:   effectiveSecrets,
	}, nil
}

func (s *Store) decryptConnectorSecretRows(kind string, rows []gen.ConnectorSecret) (SecretValues, error) {
	if len(rows) == 0 {
		return SecretValues{}, nil
	}
	if !s.HasKey() {
		return nil, connectorSecretKeyRequiredError()
	}
	out := make(SecretValues, len(rows))
	for _, row := range rows {
		value, err := s.cipher.Decrypt(kind, row.SecretName, row.Ciphertext, row.Nonce, row.Version)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(value) != "" {
			out[strings.TrimSpace(row.SecretName)] = strings.TrimSpace(value)
		}
	}
	return out, nil
}

func (s *Store) replaceConnectorSecrets(ctx context.Context, qtx *gen.Queries, kind string, secretValues SecretValues) error {
	if _, err := qtx.DeleteConnectorSecretsByKind(ctx, kind); err != nil {
		return err
	}
	if len(secretValues) == 0 {
		return nil
	}
	if !s.HasKey() {
		return connectorSecretKeyRequiredError()
	}
	for _, secretName := range sortedSecretNames(secretValues) {
		value := strings.TrimSpace(secretValues[secretName])
		if value == "" {
			continue
		}
		ciphertext, nonce, version, err := s.cipher.Encrypt(kind, secretName, value)
		if err != nil {
			return err
		}
		if _, err := qtx.UpsertConnectorSecret(ctx, gen.UpsertConnectorSecretParams{
			Kind:       kind,
			SecretName: secretName,
			Ciphertext: ciphertext,
			Nonce:      nonce,
			Version:    version,
		}); err != nil {
			return err
		}
	}
	return nil
}

func SplitRawConfig(kind string, raw []byte) ([]byte, SecretValues, error) {
	cfg, err := decodeTypedConfig(kind, raw)
	if err != nil {
		return nil, nil, err
	}
	publicCfg, secretValues, err := SplitConfig(kind, cfg)
	if err != nil {
		return nil, nil, err
	}
	publicRaw, err := EncodeConfig(publicCfg)
	if err != nil {
		return nil, nil, err
	}
	return publicRaw, secretValues, nil
}

func SplitConfig(kind string, cfg any) (any, SecretValues, error) {
	switch normalizeKind(kind) {
	case KindOkta:
		typed, ok := cfg.(OktaConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if token := strings.TrimSpace(typed.Token); token != "" {
			secrets[secretNameToken] = token
		}
		if eventHookSecret := strings.TrimSpace(typed.EventHookSecret); eventHookSecret != "" {
			secrets[secretNameEventHookSecret] = eventHookSecret
		}
		if eventBridgeSecret := strings.TrimSpace(typed.EventBridgeSecret); eventBridgeSecret != "" {
			secrets[secretNameEventBridgeSecret] = eventBridgeSecret
		}
		public.Token = ""
		public.EventHookSecret = ""
		public.EventBridgeSecret = ""
		return public, secrets, nil
	case KindGitHub:
		typed, ok := cfg.(GitHubConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if token := strings.TrimSpace(typed.Token); token != "" {
			secrets[secretNameToken] = token
		}
		public.Token = ""
		return public, secrets, nil
	case KindDatadog:
		typed, ok := cfg.(DatadogConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if apiKey := strings.TrimSpace(typed.APIKey); apiKey != "" {
			secrets[secretNameAPIKey] = apiKey
		}
		if appKey := strings.TrimSpace(typed.AppKey); appKey != "" {
			secrets[secretNameAppKey] = appKey
		}
		public.APIKey = ""
		public.AppKey = ""
		return public, secrets, nil
	case KindAWSIdentityCenter:
		typed, ok := cfg.(AWSIdentityCenterConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if secretAccessKey := strings.TrimSpace(typed.SecretAccessKey); secretAccessKey != "" {
			secrets[secretNameSecretAccessKey] = secretAccessKey
		}
		if sessionToken := strings.TrimSpace(typed.SessionToken); sessionToken != "" {
			secrets[secretNameSessionToken] = sessionToken
		}
		public.SecretAccessKey = ""
		public.SessionToken = ""
		return public, secrets, nil
	case KindEntra:
		typed, ok := cfg.(EntraConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if clientSecret := strings.TrimSpace(typed.ClientSecret); clientSecret != "" {
			secrets[secretNameClientSecret] = clientSecret
		}
		public.ClientSecret = ""
		return public, secrets, nil
	case KindGoogleWorkspace:
		typed, ok := cfg.(GoogleWorkspaceConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if serviceAccountJSON := strings.TrimSpace(typed.ServiceAccountJSON); serviceAccountJSON != "" {
			secrets[secretNameServiceAccountJSON] = serviceAccountJSON
		}
		public.ServiceAccountJSON = ""
		return public, secrets, nil
	case KindVault:
		typed, ok := cfg.(VaultConfig)
		if !ok {
			return nil, nil, typeMismatchError(kind)
		}
		typed = typed.Normalized()
		public := typed
		secrets := SecretValues{}
		if token := strings.TrimSpace(typed.Token); token != "" {
			secrets[secretNameToken] = token
		}
		if secretID := strings.TrimSpace(typed.AppRoleSecretID); secretID != "" {
			secrets[secretNameAppRoleSecretID] = secretID
		}
		public.Token = ""
		public.AppRoleSecretID = ""
		return public, secrets, nil
	default:
		return nil, nil, fmt.Errorf("unknown connector kind %q", kind)
	}
}

func ResolveConfig(kind string, publicRaw []byte, secretValues SecretValues) ([]byte, error) {
	switch normalizeKind(kind) {
	case KindOkta:
		cfg, err := DecodeOktaConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
		cfg.EventHookSecret = strings.TrimSpace(secretValues[secretNameEventHookSecret])
		cfg.EventBridgeSecret = strings.TrimSpace(secretValues[secretNameEventBridgeSecret])
		return EncodeConfig(cfg.Normalized())
	case KindGitHub:
		cfg, err := DecodeGitHubConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
		return EncodeConfig(cfg.Normalized())
	case KindDatadog:
		cfg, err := DecodeDatadogConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg.APIKey = strings.TrimSpace(secretValues[secretNameAPIKey])
		cfg.AppKey = strings.TrimSpace(secretValues[secretNameAppKey])
		return EncodeConfig(cfg.Normalized())
	case KindAWSIdentityCenter:
		cfg, err := DecodeAWSIdentityCenterConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg = cfg.Normalized()
		if cfg.AuthType == AWSIdentityCenterAuthTypeAccessKey {
			cfg.SecretAccessKey = strings.TrimSpace(secretValues[secretNameSecretAccessKey])
			cfg.SessionToken = strings.TrimSpace(secretValues[secretNameSessionToken])
		}
		return EncodeConfig(cfg.Normalized())
	case KindEntra:
		cfg, err := DecodeEntraConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg.ClientSecret = strings.TrimSpace(secretValues[secretNameClientSecret])
		return EncodeConfig(cfg.Normalized())
	case KindGoogleWorkspace:
		cfg, err := DecodeGoogleWorkspaceConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg = cfg.Normalized()
		if cfg.AuthType == GoogleWorkspaceAuthTypeServiceAccountJSON {
			cfg.ServiceAccountJSON = strings.TrimSpace(secretValues[secretNameServiceAccountJSON])
		}
		return EncodeConfig(cfg.Normalized())
	case KindVault:
		cfg, err := DecodeVaultConfig(publicRaw)
		if err != nil {
			return nil, err
		}
		cfg = cfg.Normalized()
		switch cfg.AuthType {
		case VaultAuthTypeToken:
			cfg.Token = strings.TrimSpace(secretValues[secretNameToken])
			cfg.AppRoleSecretID = ""
		case VaultAuthTypeAppRole:
			cfg.Token = ""
			cfg.AppRoleSecretID = strings.TrimSpace(secretValues[secretNameAppRoleSecretID])
		}
		return EncodeConfig(cfg.Normalized())
	default:
		return nil, fmt.Errorf("unknown connector kind %q", kind)
	}
}

func ResolveConfigWithSecretPresence(kind string, publicRaw []byte, presence map[string]bool) ([]byte, error) {
	return ResolveConfig(kind, publicRaw, placeholderSecretValues(presence))
}

func SecretPresenceByKind(secretRows []gen.ConnectorSecret) map[string]map[string]bool {
	out := make(map[string]map[string]bool)
	for _, row := range secretRows {
		kind := normalizeKind(row.Kind)
		if _, ok := out[kind]; !ok {
			out[kind] = make(map[string]bool)
		}
		out[kind][strings.TrimSpace(row.SecretName)] = true
	}
	return out
}

func decodeTypedConfig(kind string, raw []byte) (any, error) {
	switch normalizeKind(kind) {
	case KindOkta:
		return DecodeOktaConfig(raw)
	case KindGitHub:
		return DecodeGitHubConfig(raw)
	case KindDatadog:
		return DecodeDatadogConfig(raw)
	case KindAWSIdentityCenter:
		return DecodeAWSIdentityCenterConfig(raw)
	case KindEntra:
		return DecodeEntraConfig(raw)
	case KindGoogleWorkspace:
		return DecodeGoogleWorkspaceConfig(raw)
	case KindVault:
		return DecodeVaultConfig(raw)
	default:
		return nil, fmt.Errorf("unknown connector kind %q", kind)
	}
}

func placeholderSecretValues(presence map[string]bool) SecretValues {
	out := SecretValues{}
	if presence == nil {
		return out
	}
	for secretName, exists := range presence {
		if !exists {
			continue
		}
		switch secretName {
		case secretNameServiceAccountJSON:
			out[secretName] = placeholderServiceAccountJSON()
		default:
			out[secretName] = "placeholder-secret"
		}
	}
	return out
}

const placeholderServiceAccountJSONLiteral = `{"client_email":"placeholder@example.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\nplaceholder\n-----END PRIVATE KEY-----","project_id":"placeholder-project","token_uri":"https://oauth2.googleapis.com/token","type":"service_account"}`

func placeholderServiceAccountJSON() string {
	return placeholderServiceAccountJSONLiteral
}

func groupConnectorSecretsByKind(rows []gen.ConnectorSecret) map[string][]gen.ConnectorSecret {
	out := make(map[string][]gen.ConnectorSecret)
	for _, row := range rows {
		kind := normalizeKind(row.Kind)
		out[kind] = append(out[kind], row)
	}
	return out
}

func mergeSecretValues(base, override SecretValues) SecretValues {
	out := make(SecretValues)
	for secretName, value := range base {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out[strings.TrimSpace(secretName)] = trimmed
		}
	}
	for secretName, value := range override {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			out[strings.TrimSpace(secretName)] = trimmed
		}
	}
	return out
}

func sortedSecretNames(secretValues SecretValues) []string {
	names := make([]string, 0, len(secretValues))
	for secretName := range secretValues {
		if strings.TrimSpace(secretName) == "" {
			continue
		}
		names = append(names, strings.TrimSpace(secretName))
	}
	sort.Strings(names)
	return names
}

func secretAAD(kind, secretName string) []byte {
	return []byte(normalizeKind(kind) + ":" + strings.TrimSpace(secretName))
}

func connectorSecretKeyRequiredError() error {
	return fmt.Errorf("%w: set CONNECTOR_SECRET_KEY or CONNECTOR_SECRET_KEY_FILE", ErrConnectorSecretKeyRequired)
}

func typeMismatchError(kind string) error {
	return fmt.Errorf("connector config type mismatch for %q", kind)
}

func normalizeKind(kind string) string {
	return strings.ToLower(strings.TrimSpace(kind))
}
