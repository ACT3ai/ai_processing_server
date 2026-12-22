package hardware

// FreeGB is the free space, in GB, of the disk that holds path (made if missing). Runners use it to refuse a job
// before a large download instead of filling the disk half way (e.g. nsfw_check video, video_nsfw_scanner.mdx §10.3).
func FreeGB(path string) (float64, error) {
	d, err := diskUsage(path)
	if err != nil {
		return 0, err
	}
	return d.FreeGB, nil
}
