<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Cancellation;

function drivers(? string $name = null,? string $class = null) : array {
	static $drivers = array(
		'mysql'=>MySQL::class,
		'postgresql'=>PostgreSQL::class,
		'sqlite'=>SQLite::class,
		'mongodb'=>MongoDB::class,
		'redis'=>Redis::class
	);
	if(is_null($name) === false and is_null($class) === false){
		is_subclass_of($class,Connection::class) || throw new \InvalidArgumentException('The driver must implement '.Connection::class);
		$drivers[strtolower($name)] = $class;
	}
	return $drivers;
}

function register(string $name,string $class) : void {
	drivers($name,$class);
}

function create(Config | string $config) : Connection {
	$config = is_string($config) ? Config::parse($config) : $config;
	$drivers = drivers();
	if(array_key_exists($config->driver,$drivers) === false){
		throw new \InvalidArgumentException('Unknown database driver '.$config->driver.' !');
	}
	return new $drivers[$config->driver]($config);
}

function connect(Config | string $config,? Cancellation $cancellation = null) : Connection {
	$connection = create($config);
	$connection->connect($cancellation);
	return $connection;
}

function pool(Config | string $config,int $max = 10,int $min = 0,float $idleTimeout = 60,float $healthInterval = 30) : Pool {
	return new Pool($config,$max,$min,$idleTimeout,$healthInterval);
}

?>