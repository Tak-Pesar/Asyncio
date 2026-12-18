<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Database\Errors\ConnectionError;

final class Transaction implements Executor {
	private bool $active = true;
	private int $savepoints = 0;
	private array $callbacks = array();

	public function __construct(private ? \Closure $run,private ? \Closure $release,private readonly ? string $savepoint = null){
	}
	public function query(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->perform($sql,$parameters,Sql::QUERY,$cancellation);
	}
	public function execute(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->perform($sql,$parameters,Sql::EXECUTE,$cancellation);
	}
	public function stream(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Cursor {
		return $this->perform($sql,$parameters,Sql::STREAM,$cancellation);
	}
	public function prepare(string $sql,? Cancellation $cancellation = null) : Statement {
		$this->perform($sql,array(),Sql::PREPARE,$cancellation);
		return new Statement(
			$sql,
			fn(array $parameters,? Cancellation $cancellation) : Result => $this->perform($sql,$parameters,Sql::EXECUTE,$cancellation),
			fn(array $parameters,? Cancellation $cancellation) : Cursor => $this->perform($sql,$parameters,Sql::STREAM,$cancellation)
		);
	}
	public function begin(? string $isolation = null,? Cancellation $cancellation = null) : Transaction {
		$name = 'asyncio_'.(is_null($this->savepoint) ? strval(null) : substr($this->savepoint,8).chr(95)).(++$this->savepoints);
		$this->perform('SAVEPOINT '.$name,array(),Sql::QUERY,$cancellation);
		return new Transaction($this->perform(...),null,$name);
	}
	public function commit(? Cancellation $cancellation = null) : void {
		try {
			$this->perform(is_null($this->savepoint) ? 'COMMIT' : 'RELEASE SAVEPOINT '.$this->savepoint,array(),Sql::QUERY,$cancellation);
		} finally {
			$this->finish();
		}
	}
	public function rollback(? Cancellation $cancellation = null) : void {
		try {
			$this->perform(is_null($this->savepoint) ? 'ROLLBACK' : 'ROLLBACK TO SAVEPOINT '.$this->savepoint,array(),Sql::QUERY,$cancellation);
		} finally {
			$this->finish();
		}
	}
	public function run(callable $callback) : mixed {
		try {
			$result = $callback($this);
			if($this->active){
				$this->commit();
			}
			return $result;
		} catch(\Throwable $error){
			if($this->active){
				try {
					$this->rollback();
				} catch(\Throwable){
				}
			}
			throw $error;
		}
	}
	public function isActive() : bool {
		return $this->active;
	}
	public function finally(callable $callback) : self {
		if($this->active){
			$this->callbacks []= $callback(...);
		} else {
			Loop::queue($callback);
		}
		return $this;
	}
	private function perform(string $sql,array $parameters,int $mode,? Cancellation $cancellation = null) : mixed {
		if($this->active === false){
			throw new \LogicException('The transaction is not active');
		}
		try {
			return call_user_func($this->run,$sql,$parameters,$mode,$cancellation);
		} catch(ConnectionError $error){
			$this->finish();
			throw $error;
		}
	}
	private function finish() : void {
		if($this->active){
			$this->active = false;
			$release = $this->release;
			$callbacks = $this->callbacks;
			$this->run = null;
			$this->release = null;
			$this->callbacks = array();
			if(is_null($release) === false){
				$release();
			}
			foreach($callbacks as $callback){
				$callback();
			}
		}
	}
	public function __destruct(){
		if($this->active){
			$run = $this->run;
			$sql = is_null($this->savepoint) ? 'ROLLBACK' : 'ROLLBACK TO SAVEPOINT '.$this->savepoint;
			$release = $this->release;
			$callbacks = $this->callbacks;
			$this->active = false;
			Loop::queue(static function() use($run,$sql,$release,$callbacks) : void {
				try {
					$run($sql,array(),Sql::QUERY,null);
				} catch(\Throwable){
				} finally {
					if(is_null($release) === false){
						$release();
					}
					foreach($callbacks as $callback){
						$callback();
					}
				}
			});
		}
	}
}

?>