package updater

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/resource"
	"github.com/metacubex/mihomo/component/smart/lightgbm"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/vernesong/leaves"
)

var (
	lgbmAutoUpdate     bool
	lgbmUpdateInterval int

	updatingLgbm atomic.Bool
)

func LgbmAutoUpdate() bool {
	return lgbmAutoUpdate
}

func LgbmUpdateInterval() int {
	return lgbmUpdateInterval
}

func SetLgbmAutoUpdate(newAutoUpdate bool) {
	lgbmAutoUpdate = newAutoUpdate
}

func SetLgbmUpdateInterval(newUpdateInterval int) {
	lgbmUpdateInterval = newUpdateInterval
}

func UpdateLgbmModel() (err error) {
	modelUrl := lightgbm.LgbmUrl()
	if modelUrl == "" {
		modelUrl = lightgbm.GetModelDownloadURL()
	}

	vehicle := resource.NewHTTPVehicle(modelUrl, C.Path.SmartModel(), "", nil, defaultHttpTimeout, 0)
	var oldHash utils.HashType
	if buf, err := os.ReadFile(vehicle.Path()); err == nil {
		oldHash = utils.MakeHash(buf)
	}
	data, hash, err := vehicle.Read(context.Background(), oldHash)
	if err != nil {
		return fmt.Errorf("can't download LightGBM model file: %w", err)
	}
	if oldHash.Equal(hash) {
		log.Infoln("[Smart] LightGBM model is up to date")
		return nil
	}
	if len(data) == 0 {
		return fmt.Errorf("can't download LightGBM model file: no data")
	}

	tmpFile, err := os.CreateTemp("", "lgbm_model_*.bin")
	if err != nil {
		return fmt.Errorf("failed to create temp file for validation: %w", err)
	}
	tmpPath := tmpFile.Name()
	tmpFile.Close()
	defer os.Remove(tmpPath)

	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write temp file: %w", err)
	}

	_, err = leaves.LGEnsembleFromFile(tmpPath, false)
	if err != nil {
		return fmt.Errorf("invalid LightGBM model file: %s", err)
	}

	if err = vehicle.Write(data); err != nil {
		return fmt.Errorf("can't save LightGBM model file: %w", err)
	}

	defer func() {
		log.Infoln("[Smart] LightGBM model update completed")
		lightgbm.ReloadModel()
	}()

	return nil
}

func updateLgbmModel() error {
	defer runtime.GC()

	return UpdateLgbmModel()
}

var ErrGetLgbmModelUpdateSkip = errors.New("LightGBM model is updating, skip")

func UpdateLgbmModelDatabase() error {
	if !updatingLgbm.CompareAndSwap(false, true) {
		return ErrGetLgbmModelUpdateSkip
	}
	defer updatingLgbm.Store(false)

	log.Infoln("[Smart] Start updating LightGBM model")

	if err := updateLgbmModel(); err != nil {
		log.Errorln("[Smart] update LightGBM model error: %s", err.Error())
		return err
	}

	return nil
}

func getLgbmModelUpdateTime() (time.Time, error) {
	path := C.Path.SmartModel()
	if path == "" {
		return time.Time{}, fmt.Errorf("can't resolve LightGBM model in %q", C.Path.HomeDir())
	}
	fileInfo, err := os.Stat(path)
	if err == nil {
		return fileInfo.ModTime(), nil
	}
	return time.Time{}, err
}

func RegisterLgbmUpdater() {
	intervalHours := lgbmUpdateInterval
	if intervalHours <= 0 {
		log.Errorln("[Smart] Invalid update interval: %d", intervalHours)
		return
	}

	interval := time.Duration(intervalHours) * time.Hour
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		runLgbmUpdater(interval, ticker.C)
	}()
}

func runLgbmUpdater(interval time.Duration, ticks <-chan time.Time) {
	lastUpdate, err := getLgbmModelUpdateTime()
	switch {
	case errors.Is(err, os.ErrNotExist):
		log.Infoln("[Smart] LightGBM model is missing, update now")
	case err != nil:
		log.Errorln("[Smart] Get LightGBM model update time error: %s", err)
	default:
		log.Infoln("[Smart] last update time %s", lastUpdate)
	}
	if errors.Is(err, os.ErrNotExist) || (err == nil && lastUpdate.Add(interval).Before(time.Now())) {
		if err := UpdateLgbmModelDatabase(); err != nil {
			log.Errorln("[Smart] Failed to update LightGBM model at startup; will retry on the next scheduled update: %s", err)
		}
	}

	for range ticks {
		log.Infoln("[Smart] updating model every %v", interval)
		if err := UpdateLgbmModelDatabase(); err != nil {
			log.Errorln("[Smart] Failed to update LightGBM model: %s", err)
		}
	}
}
