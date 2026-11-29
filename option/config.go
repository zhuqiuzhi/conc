package option

type Config struct {
	Debug bool
}

var Conf = &Config{
	Debug: true,
}
