// Copyright 2026 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collector

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	sonicStateDBSubsystem = "sonic_state_db"
	defaultStateDBSocket  = "/var/run/redis/redis.sock"
	defaultStateDBIndex   = 6
)

var (
	sonicStateDBRedisAddress = kingpin.Flag(
		"collector.sonic_state_db.redis-address",
		"Redis address for SONiC STATE_DB. Use an absolute path or unix:// path for Unix sockets, or host:port/tcp://host:port for TCP.",
	).Default(defaultStateDBSocket).String()
	sonicStateDBDatabase = kingpin.Flag(
		"collector.sonic_state_db.database",
		"Redis database number for SONiC STATE_DB.",
	).Default(strconv.Itoa(defaultStateDBIndex)).Int()
	sonicStateDBTimeout = kingpin.Flag(
		"collector.sonic_state_db.timeout",
		"Timeout for the full SONiC STATE_DB collector scrape.",
	).Default("1s").Duration()
	sonicStateDBScanCount = kingpin.Flag(
		"collector.sonic_state_db.scan-count",
		"Redis SCAN COUNT hint for each SONiC STATE_DB sensor table.",
	).Default("100").Int()
	sonicStateDBMaxKeysPerTable = kingpin.Flag(
		"collector.sonic_state_db.max-keys-per-table",
		"Maximum number of keys to collect per SONiC STATE_DB sensor table.",
	).Default("1000").Int()
	sonicStateDBSensorInclude = kingpin.Flag(
		"collector.sonic_state_db.sensor-include",
		"Regexp of SONiC STATE_DB sensor names to include (mutually exclusive to sensor-exclude).",
	).String()
	sonicStateDBSensorExclude = kingpin.Flag(
		"collector.sonic_state_db.sensor-exclude",
		"Regexp of SONiC STATE_DB sensor names to exclude (mutually exclusive to sensor-include).",
	).String()

	stateDBFloatRE = regexp.MustCompile(`^\s*([-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?)\s*([^[:space:]]*)?`)
)

func init() {
	registerCollector(sonicStateDBSubsystem, defaultDisabled, NewSonicStateDBCollector)
}

type sonicStateDBTable struct {
	name   string
	fields []sonicStateDBField
}

type sonicStateDBField struct {
	name         string
	metricSuffix string
	help         string
	parse        func(raw string, fields map[string]string) (float64, error)
}

var sonicStateDBTables = []sonicStateDBTable{
	{
		name: "VOLTAGE_INFO",
		fields: append([]sonicStateDBField{
			sonicStateDBFloatField("voltage", "voltage_volts", "Voltage sensor value read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("minimum_voltage", "voltage_minimum_volts", "Minimum voltage sensor value recorded in SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("maximum_voltage", "voltage_maximum_volts", "Maximum voltage sensor value recorded in SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("high_threshold", "voltage_high_threshold_volts", "Voltage high threshold read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("low_threshold", "voltage_low_threshold_volts", "Voltage low threshold read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("critical_high_threshold", "voltage_critical_high_threshold_volts", "Voltage critical high threshold read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("critical_low_threshold", "voltage_critical_low_threshold_volts", "Voltage critical low threshold read from SONiC STATE_DB.", "voltage"),
		}, sonicStateDBCommonFields...),
	},
	{
		name: "CURRENT_INFO",
		fields: append([]sonicStateDBField{
			sonicStateDBFloatField("current", "current_amperes", "Current sensor value read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("minimum_current", "current_minimum_amperes", "Minimum current sensor value recorded in SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("maximum_current", "current_maximum_amperes", "Maximum current sensor value recorded in SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("high_threshold", "current_high_threshold_amperes", "Current high threshold read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("low_threshold", "current_low_threshold_amperes", "Current low threshold read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("critical_high_threshold", "current_critical_high_threshold_amperes", "Current critical high threshold read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("critical_low_threshold", "current_critical_low_threshold_amperes", "Current critical low threshold read from SONiC STATE_DB.", "current"),
		}, sonicStateDBCommonFields...),
	},
	{
		name: "TEMPERATURE_INFO",
		fields: append([]sonicStateDBField{
			sonicStateDBFloatField("temperature", "temperature_celsius", "Temperature sensor value read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("minimum_temperature", "temperature_minimum_celsius", "Minimum temperature sensor value recorded in SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("maximum_temperature", "temperature_maximum_celsius", "Maximum temperature sensor value recorded in SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("high_threshold", "temperature_high_threshold_celsius", "Temperature high threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("low_threshold", "temperature_low_threshold_celsius", "Temperature low threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("critical_high_threshold", "temperature_critical_high_threshold_celsius", "Temperature critical high threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("critical_low_threshold", "temperature_critical_low_threshold_celsius", "Temperature critical low threshold read from SONiC STATE_DB.", "temperature"),
		}, sonicStateDBCommonFields...),
	},
	{
		name: "THERMAL_INFO",
		fields: append([]sonicStateDBField{
			sonicStateDBFloatField("temperature", "temperature_celsius", "Temperature sensor value read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("minimum_temperature", "temperature_minimum_celsius", "Minimum temperature sensor value recorded in SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("maximum_temperature", "temperature_maximum_celsius", "Maximum temperature sensor value recorded in SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("high_threshold", "temperature_high_threshold_celsius", "Temperature high threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("low_threshold", "temperature_low_threshold_celsius", "Temperature low threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("critical_high_threshold", "temperature_critical_high_threshold_celsius", "Temperature critical high threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("critical_low_threshold", "temperature_critical_low_threshold_celsius", "Temperature critical low threshold read from SONiC STATE_DB.", "temperature"),
		}, sonicStateDBCommonFields...),
	},
	{
		name: "PSU_INFO",
		fields: append([]sonicStateDBField{
			sonicStateDBFloatField("temp", "psu_temperature_celsius", "PSU temperature value read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("temp_threshold", "psu_temperature_high_threshold_celsius", "PSU temperature high threshold read from SONiC STATE_DB.", "temperature"),
			sonicStateDBFloatField("voltage", "psu_voltage_volts", "PSU output voltage value read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("voltage_min_threshold", "psu_voltage_low_threshold_volts", "PSU output voltage low threshold read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("voltage_max_threshold", "psu_voltage_high_threshold_volts", "PSU output voltage high threshold read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("current", "psu_current_amperes", "PSU output current value read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("power", "psu_power_watts", "PSU output power value read from SONiC STATE_DB.", "power"),
			sonicStateDBFloatField("power_warning_suppress_threshold", "psu_power_warning_suppress_threshold_watts", "PSU power warning suppress threshold read from SONiC STATE_DB.", "power"),
			sonicStateDBFloatField("power_critical_threshold", "psu_power_critical_threshold_watts", "PSU power critical threshold read from SONiC STATE_DB.", "power"),
			sonicStateDBBoolField("power_overload", "psu_power_overload", "Whether the SONiC STATE_DB PSU reports power overload."),
			sonicStateDBFloatField("input_current", "psu_input_current_amperes", "PSU input current value read from SONiC STATE_DB.", "current"),
			sonicStateDBFloatField("input_voltage", "psu_input_voltage_volts", "PSU input voltage value read from SONiC STATE_DB.", "voltage"),
			sonicStateDBFloatField("max_power", "psu_max_power_watts", "PSU maximum supplied power read from SONiC STATE_DB.", "power"),
			sonicStateDBBoolField("presence", "presence", "Whether the SONiC STATE_DB device reports presence."),
			sonicStateDBBoolField("status", "status", "Whether the SONiC STATE_DB device reports good status."),
			sonicStateDBBoolField("is_replaceable", "is_replaceable", "Whether the SONiC STATE_DB sensor reports a replaceable device."),
			sonicStateDBTimestampField("timestamp", "timestamp_seconds", "Timestamp of the SONiC STATE_DB sensor update."),
		}),
	},
	{
		name: "FAN_INFO",
		fields: []sonicStateDBField{
			sonicStateDBBoolField("presence", "presence", "Whether the SONiC STATE_DB device reports presence."),
			sonicStateDBBoolField("status", "status", "Whether the SONiC STATE_DB device reports good status."),
			sonicStateDBFloatField("speed", "fan_speed", "Fan speed value read from SONiC STATE_DB.", ""),
			sonicStateDBFloatField("speed_target", "fan_speed_target", "Fan target speed value read from SONiC STATE_DB.", ""),
			sonicStateDBBoolField("is_under_speed", "fan_under_speed", "Whether the SONiC STATE_DB fan reports under-speed status."),
			sonicStateDBBoolField("is_over_speed", "fan_over_speed", "Whether the SONiC STATE_DB fan reports over-speed status."),
			sonicStateDBBoolField("is_replaceable", "is_replaceable", "Whether the SONiC STATE_DB sensor reports a replaceable device."),
			sonicStateDBTimestampField("timestamp", "timestamp_seconds", "Timestamp of the SONiC STATE_DB sensor update."),
		},
	},
}

var sonicStateDBCommonFields = []sonicStateDBField{
	sonicStateDBBoolField("warning_status", "warning_status", "Whether the SONiC STATE_DB sensor reports a warning status."),
	sonicStateDBBoolField("is_replaceable", "is_replaceable", "Whether the SONiC STATE_DB sensor reports a replaceable device."),
	sonicStateDBTimestampField("timestamp", "timestamp_seconds", "Timestamp of the SONiC STATE_DB sensor update."),
}

func sonicStateDBFloatField(name string, metricSuffix string, help string, unitType string) sonicStateDBField {
	return sonicStateDBField{
		name:         name,
		metricSuffix: metricSuffix,
		help:         help,
		parse: func(raw string, fields map[string]string) (float64, error) {
			return parseSonicStateDBFloatWithUnit(raw, fields["unit"], unitType)
		},
	}
}

func sonicStateDBBoolField(name string, metricSuffix string, help string) sonicStateDBField {
	return sonicStateDBField{
		name:         name,
		metricSuffix: metricSuffix,
		help:         help,
		parse: func(raw string, _ map[string]string) (float64, error) {
			return parseSonicStateDBBool(raw)
		},
	}
}

func sonicStateDBTimestampField(name string, metricSuffix string, help string) sonicStateDBField {
	return sonicStateDBField{
		name:         name,
		metricSuffix: metricSuffix,
		help:         help,
		parse: func(raw string, _ map[string]string) (float64, error) {
			return parseSonicStateDBTimestamp(raw)
		},
	}
}

type sonicStateDBClient interface {
	close() error
	scanKeys(ctx context.Context, match string, count int, maxKeys int) ([]string, error)
	hgetall(ctx context.Context, key string) (map[string]string, error)
}

type sonicStateDBCollector struct {
	logger          *slog.Logger
	redisAddress    string
	database        int
	timeout         time.Duration
	scanCount       int
	maxKeysPerTable int
	sensorFilter    deviceFilter
	descs           map[string]*prometheus.Desc
	newClient       func(ctx context.Context) (sonicStateDBClient, error)
}

// NewSonicStateDBCollector returns a collector that exposes sensor values cached
// in SONiC STATE_DB instead of reading physical devices during each scrape.
func NewSonicStateDBCollector(logger *slog.Logger) (Collector, error) {
	if *sonicStateDBSensorInclude != "" && *sonicStateDBSensorExclude != "" {
		return nil, errors.New("--collector.sonic_state_db.sensor-include and --collector.sonic_state_db.sensor-exclude are mutually exclusive")
	}
	if *sonicStateDBDatabase < 0 {
		return nil, errors.New("--collector.sonic_state_db.database must be greater than or equal to 0")
	}
	if *sonicStateDBTimeout <= 0 {
		return nil, errors.New("--collector.sonic_state_db.timeout must be greater than 0")
	}
	if *sonicStateDBScanCount <= 0 {
		return nil, errors.New("--collector.sonic_state_db.scan-count must be greater than 0")
	}
	if *sonicStateDBMaxKeysPerTable <= 0 {
		return nil, errors.New("--collector.sonic_state_db.max-keys-per-table must be greater than 0")
	}

	c := &sonicStateDBCollector{
		logger:          logger,
		redisAddress:    *sonicStateDBRedisAddress,
		database:        *sonicStateDBDatabase,
		timeout:         *sonicStateDBTimeout,
		scanCount:       *sonicStateDBScanCount,
		maxKeysPerTable: *sonicStateDBMaxKeysPerTable,
		sensorFilter:    newDeviceFilter(*sonicStateDBSensorExclude, *sonicStateDBSensorInclude),
		descs:           newSonicStateDBDescs(),
	}
	c.newClient = func(ctx context.Context) (sonicStateDBClient, error) {
		return newSonicStateDBRedisClient(ctx, c.redisAddress, c.database, c.timeout)
	}

	return c, nil
}

func newSonicStateDBDescs() map[string]*prometheus.Desc {
	descs := map[string]*prometheus.Desc{
		"info": prometheus.NewDesc(
			prometheus.BuildFQName(namespace, sonicStateDBSubsystem, "info"),
			"Non-numeric SONiC STATE_DB field value.",
			[]string{"table", "sensor", "field", "value"},
			nil,
		),
	}

	for _, table := range sonicStateDBTables {
		for _, field := range table.fields {
			if _, ok := descs[field.metricSuffix]; ok {
				continue
			}
			descs[field.metricSuffix] = prometheus.NewDesc(
				prometheus.BuildFQName(namespace, sonicStateDBSubsystem, field.metricSuffix),
				field.help,
				[]string{"table", "sensor"},
				nil,
			)
		}
	}

	return descs
}

func (c *sonicStateDBCollector) Update(ch chan<- prometheus.Metric) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	client, err := c.newClient(ctx)
	if err != nil {
		return err
	}
	defer client.close()

	metrics := 0
	for _, table := range sonicStateDBTables {
		collected, err := c.updateTable(ctx, client, table, ch)
		if err != nil {
			return err
		}
		metrics += collected
	}
	if metrics == 0 {
		return ErrNoData
	}

	return nil
}

func (c *sonicStateDBCollector) updateTable(ctx context.Context, client sonicStateDBClient, table sonicStateDBTable, ch chan<- prometheus.Metric) (int, error) {
	keys, err := client.scanKeys(ctx, table.name+"|*", c.scanCount, c.maxKeysPerTable)
	if err != nil {
		return 0, err
	}
	sort.Strings(keys)

	metrics := 0
	for _, key := range keys {
		sensor, ok := strings.CutPrefix(key, table.name+"|")
		if !ok || sensor == "" {
			continue
		}
		if c.sensorFilter.ignored(sensor) {
			c.logger.Debug("ignoring SONiC STATE_DB sensor", "table", table.name, "sensor", sensor)
			continue
		}

		fields, err := client.hgetall(ctx, key)
		if err != nil {
			return metrics, err
		}
		if len(fields) == 0 {
			continue
		}

		handledFields := make(map[string]struct{}, len(table.fields))
		for _, field := range table.fields {
			raw, ok := fields[field.name]
			if !ok {
				continue
			}
			handledFields[field.name] = struct{}{}

			value, err := field.parse(raw, fields)
			if err != nil {
				c.logger.Debug("ignoring unparseable SONiC STATE_DB sensor field", "table", table.name, "key", key, "field", field.name, "value", raw)
				continue
			}

			desc, ok := c.descs[field.metricSuffix]
			if !ok {
				return metrics, fmt.Errorf("missing metric descriptor for %q", field.metricSuffix)
			}

			ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, table.name, sensor)
			metrics++
		}

		infoDesc, ok := c.descs["info"]
		if !ok {
			return metrics, errors.New("missing metric descriptor for SONiC STATE_DB info fields")
		}
		for _, fieldName := range sortedUnhandledStateDBFields(fields, handledFields) {
			raw := strings.TrimSpace(fields[fieldName])
			if !isSonicStateDBInfoValue(raw) {
				continue
			}
			ch <- prometheus.MustNewConstMetric(infoDesc, prometheus.GaugeValue, 1, table.name, sensor, fieldName, raw)
			metrics++
		}
	}

	return metrics, nil
}

func parseSonicStateDBFloat(raw string) (float64, error) {
	return parseSonicStateDBFloatWithUnit(raw, "", "")
}

func parseSonicStateDBFloatWithUnit(raw string, declaredUnit string, unitType string) (float64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, errors.New("empty value")
	}
	if value, err := strconv.ParseFloat(raw, 64); err == nil {
		return convertSonicStateDBUnit(value, declaredUnit, unitType)
	}

	matches := stateDBFloatRE.FindStringSubmatch(raw)
	if len(matches) < 2 {
		return 0, fmt.Errorf("not a float: %q", raw)
	}

	value, err := strconv.ParseFloat(matches[1], 64)
	if err != nil {
		return 0, err
	}

	unit := declaredUnit
	if unit == "" && len(matches) > 2 {
		unit = matches[2]
	}

	return convertSonicStateDBUnit(value, unit, unitType)
}

func convertSonicStateDBUnit(value float64, unit string, unitType string) (float64, error) {
	unit = strings.ToLower(strings.TrimSpace(unit))
	switch unitType {
	case "voltage":
		switch unit {
		case "mv", "millivolt", "millivolts":
			return value / 1000, nil
		default:
			return value, nil
		}
	case "current":
		switch unit {
		case "ma", "milliamp", "milliamps", "milliampere", "milliamperes":
			return value / 1000, nil
		default:
			return value, nil
		}
	default:
		return value, nil
	}
}

func parseSonicStateDBBool(raw string) (float64, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "yes", "up", "ok", "good", "1":
		return 1, nil
	case "false", "no", "down", "not ok", "fault", "0":
		return 0, nil
	default:
		return 0, fmt.Errorf("not a boolean: %q", raw)
	}
}

func parseSonicStateDBTimestamp(raw string) (float64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, errors.New("empty timestamp")
	}

	if value, err := strconv.ParseFloat(raw, 64); err == nil {
		return value, nil
	}

	timestamp, err := time.ParseInLocation("20060102 15:04:05", raw, time.UTC)
	if err != nil {
		return 0, err
	}

	return float64(timestamp.Unix()), nil
}

func sortedUnhandledStateDBFields(fields map[string]string, handledFields map[string]struct{}) []string {
	fieldNames := make([]string, 0, len(fields))
	for fieldName := range fields {
		if _, ok := handledFields[fieldName]; ok {
			continue
		}
		fieldNames = append(fieldNames, fieldName)
	}
	sort.Strings(fieldNames)

	return fieldNames
}

func isSonicStateDBInfoValue(value string) bool {
	if value == "" {
		return false
	}
	switch strings.ToLower(value) {
	case "n/a", "na", "none", "null", "unknown":
		return false
	default:
		return true
	}
}

type sonicStateDBRedisClient struct {
	conn    net.Conn
	reader  *bufio.Reader
	timeout time.Duration
}

func newSonicStateDBRedisClient(ctx context.Context, address string, database int, timeout time.Duration) (*sonicStateDBRedisClient, error) {
	network, dialAddress := sonicStateDBRedisNetwork(address)
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, network, dialAddress)
	if err != nil {
		return nil, err
	}

	client := &sonicStateDBRedisClient{
		conn:    conn,
		reader:  bufio.NewReader(conn),
		timeout: timeout,
	}
	if _, err := client.do(ctx, "SELECT", strconv.Itoa(database)); err != nil {
		conn.Close()
		return nil, err
	}

	return client, nil
}

func sonicStateDBRedisNetwork(address string) (string, string) {
	if strings.HasPrefix(address, "unix://") {
		return "unix", strings.TrimPrefix(address, "unix://")
	}
	if strings.HasPrefix(address, "tcp://") {
		return "tcp", strings.TrimPrefix(address, "tcp://")
	}
	if strings.HasPrefix(address, "/") {
		return "unix", address
	}
	return "tcp", address
}

func (c *sonicStateDBRedisClient) close() error {
	return c.conn.Close()
}

func (c *sonicStateDBRedisClient) scanKeys(ctx context.Context, match string, count int, maxKeys int) ([]string, error) {
	keys := make([]string, 0)
	cursor := "0"

	for {
		response, err := c.do(ctx, "SCAN", cursor, "MATCH", match, "COUNT", strconv.Itoa(count))
		if err != nil {
			return nil, err
		}

		nextCursor, scanKeys, err := parseRedisScanResponse(response)
		if err != nil {
			return nil, err
		}

		keys = append(keys, scanKeys...)
		if len(keys) > maxKeys {
			return nil, fmt.Errorf("SONiC STATE_DB table scan for %q exceeded max key limit %d", match, maxKeys)
		}

		if nextCursor == "0" {
			break
		}
		cursor = nextCursor
	}

	return keys, nil
}

func (c *sonicStateDBRedisClient) hgetall(ctx context.Context, key string) (map[string]string, error) {
	response, err := c.do(ctx, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	if response == nil {
		return nil, nil
	}

	return parseRedisStringMap(response)
}

func (c *sonicStateDBRedisClient) do(ctx context.Context, args ...string) (any, error) {
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	} else if c.timeout > 0 {
		if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
			return nil, err
		}
	}

	if err := writeRedisCommand(c.conn, args...); err != nil {
		return nil, err
	}

	return readRedisValue(c.reader)
}

func writeRedisCommand(w io.Writer, args ...string) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}

	_, err := w.Write(b.Bytes())
	return err
}

func parseRedisScanResponse(response any) (string, []string, error) {
	values, ok := response.([]any)
	if !ok || len(values) != 2 {
		return "", nil, fmt.Errorf("unexpected SCAN response type %T", response)
	}

	cursor, ok := values[0].(string)
	if !ok {
		return "", nil, fmt.Errorf("unexpected SCAN cursor type %T", values[0])
	}

	rawKeys, ok := values[1].([]any)
	if !ok {
		return "", nil, fmt.Errorf("unexpected SCAN keys type %T", values[1])
	}

	keys := make([]string, 0, len(rawKeys))
	for _, rawKey := range rawKeys {
		key, ok := rawKey.(string)
		if !ok {
			return "", nil, fmt.Errorf("unexpected SCAN key type %T", rawKey)
		}
		keys = append(keys, key)
	}

	return cursor, keys, nil
}

func parseRedisStringMap(response any) (map[string]string, error) {
	values, ok := response.([]any)
	if !ok {
		return nil, fmt.Errorf("unexpected Redis hash response type %T", response)
	}
	if len(values)%2 != 0 {
		return nil, fmt.Errorf("unexpected Redis hash response length %d", len(values))
	}

	result := make(map[string]string, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		field, ok := values[i].(string)
		if !ok {
			return nil, fmt.Errorf("unexpected Redis hash field type %T", values[i])
		}
		value, ok := values[i+1].(string)
		if !ok {
			return nil, fmt.Errorf("unexpected Redis hash value type %T", values[i+1])
		}
		result[field] = value
	}

	return result, nil
}

func readRedisValue(r *bufio.Reader) (any, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	switch prefix {
	case '+':
		return readRedisLine(r)
	case '-':
		line, err := readRedisLine(r)
		if err != nil {
			return nil, err
		}
		return nil, errors.New(line)
	case ':':
		line, err := readRedisLine(r)
		if err != nil {
			return nil, err
		}
		return strconv.ParseInt(line, 10, 64)
	case '$':
		return readRedisBulkString(r)
	case '*':
		return readRedisArray(r)
	default:
		return nil, fmt.Errorf("unknown Redis response prefix %q", prefix)
	}
}

func readRedisLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}

	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func readRedisBulkString(r *bufio.Reader) (any, error) {
	line, err := readRedisLine(r)
	if err != nil {
		return nil, err
	}

	length, err := strconv.Atoi(line)
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return nil, nil
	}
	if length < -1 {
		return nil, fmt.Errorf("invalid Redis bulk string length %d", length)
	}

	buf := make([]byte, length+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	if string(buf[length:]) != "\r\n" {
		return nil, errors.New("invalid Redis bulk string terminator")
	}

	return string(buf[:length]), nil
}

func readRedisArray(r *bufio.Reader) (any, error) {
	line, err := readRedisLine(r)
	if err != nil {
		return nil, err
	}

	length, err := strconv.Atoi(line)
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return nil, nil
	}
	if length < -1 {
		return nil, fmt.Errorf("invalid Redis array length %d", length)
	}

	values := make([]any, 0, length)
	for range length {
		value, err := readRedisValue(r)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}

	return values, nil
}
