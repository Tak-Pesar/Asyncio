<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Sync\Lock;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Promise\Future;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Database\Errors\DatabaseError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\CancelledError;

use function Tak\Asyncio\async;

abstract class Sql implements Connection , Executor {
	public const int QUERY = 0;
	public const int EXECUTE = 1;
	public const int STREAM = 2;
	public const int PREPARE = 3;

	public const array ISOLATIONS = array('READ UNCOMMITTED','READ COMMITTED','REPEATABLE READ','SERIALIZABLE');

	protected Config $config;
	protected Stream $stream;
	protected int $generation = 0;
	protected string $placeholder = 'question';
	protected bool $backslashes = true;
	protected float $grace = 5;
	private Mutex $session;
	private Mutex $busy;
	private bool $closed = false;
	private bool $transacting = false;
	private array $parsed = array();

	public function __construct(Config | string $config){
		$this->config = is_string($config) ? Config::parse($config) : $config;
		$this->stream = new Stream($this->config);
		$this->session = new Mutex;
		$this->busy = new Mutex;
	}
	abstract protected function handshake() : void;

	abstract protected function rows(string $sql,array $parameters,bool $prepared) : \Generator;

	abstract protected function describe(string $sql) : void;

	abstract protected function forget(string $sql) : void;

	abstract protected function probe() : void;

	abstract protected function quit() : void;

	abstract public function inTransaction() : bool;

	protected function alive() : bool {
		return $this->stream->isAlive();
	}
	protected function lost() : bool {
		return $this->stream->isClosed();
	}
	protected function drop() : void {
		$this->stream->close();
	}
	protected function interrupt() : void {
		$this->drop();
	}
	protected function beginning(? string $isolation) : array {
		return array(is_null($isolation) ? 'BEGIN' : 'BEGIN ISOLATION LEVEL '.$isolation);
	}
	public function connect(? Cancellation $cancellation = null) : void {
		$this->run(function(Lock $lock) : void {
			$this->closed = false;
			if($this->alive() === false){
				$this->establish();
			}
		},$cancellation);
	}
	public function query(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->run(fn(Lock $lock) : Result => $this->collect($this->dispatch($sql,$parameters,false)),$cancellation);
	}
	public function execute(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->run(fn(Lock $lock) : Result => $this->collect($this->dispatch($sql,$parameters,true)),$cancellation);
	}
	public function stream(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Cursor {
		return $this->run(fn(Lock $lock) : Cursor => $this->cursor($this->dispatch($sql,$parameters,false),$lock),$cancellation);
	}
	public function prepare(string $sql,? Cancellation $cancellation = null) : Statement {
		$this->run(function(Lock $lock) use($sql) : void {
			$this->ready();
			$this->describe($this->bind($sql,null)[0]);
		},$cancellation);
		return new Statement(
			$sql,
			fn(array $parameters,? Cancellation $cancellation) : Result => $this->execute($sql,$parameters,$cancellation),
			fn(array $parameters,? Cancellation $cancellation) : Cursor => $this->run(fn(Lock $lock) : Cursor => $this->cursor($this->dispatch($sql,$parameters,true),$lock),$cancellation),
			fn() : null => $this->discard($sql)
		);
	}
	public function begin(? string $isolation = null,? Cancellation $cancellation = null) : Transaction {
		if(is_null($isolation) === false){
			$isolation = strtoupper(trim($isolation));
			in_array($isolation,self::ISOLATIONS,true) || throw new \InvalidArgumentException('Invalid isolation level !');
		}
		return $this->run(function(Lock $lock) use($isolation) : Transaction {
			$this->ready();
			foreach($this->beginning($isolation) as $sql){
				$this->collect($this->rows($sql,array(),false));
			}
			$this->transacting = true;
			return new Transaction($this->inside(...),function() use($lock) : void {
				$this->transacting = false;
				$lock->release();
			});
		},$cancellation);
	}
	public function transaction(callable $callback,? string $isolation = null,? Cancellation $cancellation = null) : mixed {
		$transaction = $this->begin($isolation,$cancellation);
		try {
			$result = $callback($transaction);
			if($transaction->isActive()){
				$transaction->commit();
			}
			return $result;
		} catch(\Throwable $error){
			if($transaction->isActive()){
				try {
					$transaction->rollback();
				} catch(\Throwable){
				}
			}
			throw $error;
		}
	}
	public function ping(? Cancellation $cancellation = null) : bool {
		try {
			$this->run(function(Lock $lock) : void {
				$this->ready();
				$this->probe();
			},$cancellation);
			return true;
		} catch(DatabaseError){
			return false;
		}
	}
	public function isAlive() : bool {
		return $this->alive();
	}
	public function isClosed() : bool {
		return $this->closed or $this->lost();
	}
	public function isIdle() : bool {
		return $this->transacting === false and $this->lost() === false and $this->inTransaction() === false;
	}
	public function close() : void {
		$this->closed = true;
		if($this->lost() === false){
			try {
				$this->quit();
			} catch(\Throwable){
			}
			$this->drop();
		}
	}
	public function getConfig() : Config {
		return $this->config;
	}
	private function inside(string $sql,array $parameters,int $mode,? Cancellation $cancellation = null) : mixed {
		return $this->run(function(Lock $lock) use($sql,$parameters,$mode) : mixed {
			if($this->lost()){
				throw new ConnectionError('The connection was lost inside a transaction');
			}
			if($mode === self::PREPARE){
				return $this->describe($this->bind($sql,null)[0]);
			}
			list($query,$values) = $this->bind($sql,$parameters);
			$rows = $this->rows($query,$values,$mode === self::EXECUTE || empty($values) === false);
			return $mode === self::STREAM ? $this->cursor($rows,$lock) : $this->collect($rows);
		},$cancellation,$this->busy);
	}
	private function discard(string $sql) : void {
		if($this->lost() === false){
			Loop::queue(function() use($sql) : void {
				try {
					$this->run(function(Lock $lock) use($sql) : void {
						if($this->lost() === false){
							$this->forget($this->bind($sql,null)[0]);
						}
					},null,$this->transacting ? $this->busy : null);
				} catch(\Throwable){
				}
			});
		}
	}
	private function dispatch(string $sql,array $parameters,bool $prepared) : \Generator {
		$this->ready();
		list($query,$values) = $this->bind($sql,$parameters);
		return $this->rows($query,$values,$prepared || empty($values) === false);
	}
	private function ready() : void {
		if($this->alive() === false){
			if($this->closed){
				throw new ConnectionError('The connection is closed');
			}
			$this->establish();
		}
	}
	protected function establish() : void {
		$this->stream->connect();
		try {
			$this->handshake();
		} catch(\Throwable $error){
			$this->stream->close();
			throw $error;
		}
		$this->generation++;
	}
	private function collect(\Generator $generator) : Result {
		$first = null;
		$last = null;
		$rows = array();
		$columns = array();
		foreach($generator as $kind => $item){
			if($kind === 'row'){
				$rows []= $item;
			} else if($kind === 'columns'){
				$columns = $item;
			} else {
				$result = new Result($rows,$columns,...$item);
				$rows = array();
				$columns = array();
				if(is_null($last)){
					$first = $result;
				} else {
					$last->next = $result;
				}
				$last = $result;
			}
		}
		return $first ?? new Result;
	}
	private function cursor(\Generator $generator,Lock $lock) : Cursor {
		$columns = array();
		try {
			while($generator->valid() and $generator->key() !== 'row'){
				if($generator->key() === 'columns'){
					$columns = $generator->current();
				}
				$generator->next();
			}
		} catch(\Throwable $error){
			$lock->release();
			throw $error;
		}
		$fetch = static function() use($generator) : ? array {
			while($generator->valid()){
				$kind = $generator->key();
				$item = $generator->current();
				$generator->next();
				if($kind === 'row'){
					return $item;
				}
			}
			return null;
		};
		$close = static function(bool $exhausted) use($generator,$lock) : void {
			try {
				while($generator->valid()){
					$generator->next();
				}
			} catch(\Throwable){
			} finally {
				$lock->release();
			}
		};
		return new Cursor($fetch,$close,$columns);
	}
	protected function run(\Closure $operation,? Cancellation $cancellation = null,? Mutex $mutex = null) : mixed {
		$mutex ??= $this->session;
		if(is_null($cancellation)){
			$lock = $mutex->acquire();
			$keep = false;
			try {
				$result = $operation($lock);
				$keep = $result instanceof Cursor || $result instanceof Transaction;
				return $result;
			} finally {
				if($keep === false){
					$lock->release();
				}
			}
		}
		if($cancellation->isRequested()){
			throw new CancelledError('The operation was cancelled before it started');
		}
		$started = false;
		$abandoned = false;
		$done = new DeferredFuture;
		$future = async(static function() use($operation,$mutex,$done,&$started,&$abandoned) : mixed {
			$lock = $mutex->acquire();
			$keep = false;
			try {
				if($abandoned){
					return null;
				}
				$started = true;
				$result = $operation($lock);
				$keep = $result instanceof Cursor || $result instanceof Transaction;
				if($abandoned and $keep){
					$result instanceof Cursor ? $result->close() : $result->rollback();
				}
				return $result;
			} finally {
				if($keep === false){
					$lock->release();
				}
				$done->complete();
			}
		});
		try {
			return $future->await($cancellation);
		} catch(\Throwable $error){
			if($done->isComplete() === false and $cancellation->isRequested()){
				$abandoned = true;
				if($started){
					Loop::queue($this->abort(...),$done->getFuture());
				}
				throw new CancelledError('The operation was cancelled , '.$error->getMessage(),0,$error);
			}
			throw $error;
		}
	}
	private function abort(Future $done) : void {
		try {
			$this->interrupt();
			$done->await(new TimeoutCancellation($this->grace));
		} catch(\Throwable){
			$this->drop();
		}
	}
	protected function bind(string $sql,? array $parameters) : array {
		if(is_array($parameters) and (empty($parameters) or (array_is_list($parameters) and ($this->placeholder === 'question' or str_contains($sql,chr(63)) === false)))){
			return array($sql,$parameters);
		}
		if(array_key_exists($sql,$this->parsed) === false){
			if(count($this->parsed) >= 256){
				array_shift($this->parsed);
			}
			$this->parsed[$sql] = $this->parse($sql);
		}
		list($query,$names,$positional,$native) = $this->parsed[$sql];
		if($native){
			return array($sql,is_null($parameters) ? array() : array_values($parameters));
		}
		if(is_null($parameters)){
			return array($query,array());
		}
		if(array_is_list($parameters)){
			if(count($parameters) !== $positional){
				throw new \InvalidArgumentException('The query expects '.$positional.' parameters , '.count($parameters).' given');
			}
			return array($query,$parameters);
		}
		$values = array();
		foreach($names as $name){
			if(array_key_exists($name,$parameters)){
				$values []= $parameters[$name];
			} else if(array_key_exists(chr(58).$name,$parameters)){
				$values []= $parameters[chr(58).$name];
			} else {
				throw new \InvalidArgumentException('The named parameter '.$name.' is missing');
			}
		}
		return array($query,$values);
	}
	private function parse(string $sql) : array {
		$names = array();
		$index = array();
		$positional = 0;
		$native = false;
		if($this->backslashes){
			$pattern = '~\'(?:[^\'\\\\]|\\\\.|\'\')*\'|"(?:[^"\\\\]|\\\\.|"")*"|`(?:[^`]|``)*`|--[^\n]*|\#[^\n]*|/\*.*?\*/|:=|\?|:(?<name>[A-Za-z_][A-Za-z0-9_]*)~s';
		} else {
			$pattern = '~[eE]\'(?:[^\'\\\\]|\\\\.|\'\')*\'|\'(?:[^\']|\'\')*\'|"(?:[^"]|"")*"|--[^\n]*|/\*.*?\*/|\$(?<tag>[A-Za-z_]*)\$.*?\$\k<tag>\$|\$\d+|::|\?\?|\?|:(?<name>[A-Za-z_][A-Za-z0-9_]*)~s';
		}
		$query = preg_replace_callback($pattern,function(array $match) use(&$names,&$index,&$positional,&$native) : string {
			$token = $match[0];
			if($token[0] === chr(36) and ctype_digit(substr($token,1))){
				$native = true;
				return $token;
			} else if($token === chr(63)){
				$positional++;
				return $this->placeholder === 'question' ? $token : chr(36).$positional;
			} else if($token === chr(63).chr(63)){
				return $this->placeholder === 'question' ? $token : chr(63);
			} else if(isset($match['name']) and $match['name'] !== strval(null) and $token[0] === chr(58)){
				$name = $match['name'];
				if($this->placeholder === 'question'){
					$names []= $name;
					return chr(63);
				} else {
					if(array_key_exists($name,$index) === false){
						$names []= $name;
						$index[$name] = count($names);
					}
					return chr(36).$index[$name];
				}
			} else {
				return $token;
			}
		},$sql);
		return array(is_string($query) ? $query : $sql,$names,$positional,$native);
	}
	public function __destruct(){
		if($this->lost() === false){
			try {
				$this->quit();
			} catch(\Throwable){
			}
			$this->drop();
		}
	}
}

?>