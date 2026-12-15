<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Database\SQLite\Engine;

final class SQLite extends Sql {
	private Engine $engine;
	private bool $opened = false;

	public function __construct(Config | string $config){
		parent::__construct($config);
		$this->backslashes = false;
		$path = strval($this->config->database);
		$this->engine = new Engine(
			$path === strval(null) ? ':memory:' : $path,
			$this->config->flag('readonly') || $this->config->option('mode') === 'ro',
			max(0,floatval($this->config->option('busy_timeout',5000))) / 1000,
			$this->config->flag('synchronous',true),
			intval($this->config->option('page_size',4096)),
			intval($this->config->option('cache_size',2000)),
			max(1,intval($this->config->option('slice',2048)))
		);
	}
	public function getPath() : string {
		return $this->engine->getPager()->path;
	}
	public function isMemory() : bool {
		return $this->engine->getPager()->isMemory();
	}
	public function inTransaction() : bool {
		return $this->engine->inTransaction();
	}
	protected function alive() : bool {
		return $this->engine->isOpen() and $this->opened;
	}
	protected function lost() : bool {
		return $this->opened === false;
	}
	protected function drop() : void {
		$this->opened = false;
		$this->engine->close();
	}
	protected function interrupt() : void {
		$this->engine->interrupt();
	}
	protected function establish() : void {
		$this->engine->open();
		$this->opened = true;
		$this->generation++;
	}
	protected function handshake() : void {
		$this->engine->open();
	}
	protected function beginning(? string $isolation) : array {
		return array(is_null($isolation) ? 'BEGIN' : 'BEGIN IMMEDIATE');
	}
	protected function rows(string $sql,array $parameters,bool $prepared) : \Generator {
		return $this->engine->execute($sql,$parameters);
	}
	protected function describe(string $sql) : void {
		$this->engine->prepare($sql);
	}
	protected function forget(string $sql) : void {
	}
	protected function probe() : void {
		foreach($this->engine->execute('SELECT 1') as $item){
		}
	}
	protected function quit() : void {
		$this->engine->close();
	}
}

?>