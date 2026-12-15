<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Database\MongoDB\Bson;

use Tak\Asyncio\Database\MongoDB\Binary;

use Tak\Asyncio\Database\MongoDB\Collection;

use Tak\Asyncio\Database\Errors\DatabaseError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

final class MongoDB implements Connection {
	private const int OP_MSG = 2013;
	public const array SEQUENCES = array('insert'=>'documents','update'=>'updates','delete'=>'deletes');

	private Config $config;
	private Stream $stream;
	private Mutex $mutex;
	private array $pending = array();
	private bool $reading = false;
	private bool $closed = false;
	private int $request = 0;
	private array $server = array();

	public function __construct(Config | string $config){
		$this->config = is_string($config) ? Config::parse($config) : $config;
		$this->stream = new Stream($this->config);
		$this->mutex = new Mutex;
	}
	public function connect(? Cancellation $cancellation = null) : void {
		$this->closed = false;
		$this->ready();
	}
	public function command(array | object $command,? string $database = null,? Cancellation $cancellation = null) : array {
		$this->ready();
		$command = is_object($command) ? get_object_vars($command) : $command;
		$command['$db'] = $database ?? $this->getDatabase();
		$id = $this->request = ($this->request + 1) & 0x7fffffff;
		$deferred = new DeferredFuture;
		$this->pending[$id] = $deferred;
		if($this->reading === false){
			$this->reading = true;
			Loop::queue($this->reader(...));
		}
		try {
			$this->stream->send(self::message($id,$command));
		} catch(\Throwable $error){
			$this->fail($error);
		}
		try {
			$reply = $deferred->getFuture()->await($cancellation);
		} catch(DatabaseError $error){
			throw $error;
		} catch(\Throwable $error){
			unset($this->pending[$id]);
			throw new CancelledError('The operation was cancelled , '.$error->getMessage(),0,$error);
		}
		return self::check($reply);
	}
	public function collection(string $name,? string $database = null) : Collection {
		return new Collection($this,$database ?? $this->getDatabase(),$name);
	}
	public function __get(string $name) : Collection {
		return $this->collection($name);
	}
	public function listDatabases(? Cancellation $cancellation = null) : array {
		return array_column($this->command(array('listDatabases'=>1,'nameOnly'=>true),'admin',$cancellation)['databases'],'name');
	}
	public function listCollections(? string $database = null,? Cancellation $cancellation = null) : array {
		$database ??= $this->getDatabase();
		$reply = $this->command(array('listCollections'=>1,'nameOnly'=>true),$database,$cancellation);
		return array_column($this->cursor($reply['cursor'],$database,null)->all(),'name');
	}
	public function dropDatabase(? string $database = null,? Cancellation $cancellation = null) : void {
		$this->command(array('dropDatabase'=>1),$database,$cancellation);
	}
	public function cursor(array $cursor,string $database,? int $batchSize) : Cursor {
		$buffer = $cursor['firstBatch'] ?? $cursor['nextBatch'] ?? array();
		$id = $cursor['id'];
		$collection = substr(strval($cursor['ns']),strlen($database) + 1);
		$position = 0;
		$fetch = function() use(&$buffer,&$id,&$position,$collection,$database,$batchSize) : ? array {
			while($position >= count($buffer)){
				if($id === 0){
					return null;
				}
				$command = array('getMore'=>new MongoDB\Int64($id),'collection'=>$collection);
				if(is_null($batchSize) === false and $batchSize > 0){
					$command['batchSize'] = $batchSize;
				}
				$id = 0;
				$next = $this->command($command,$database)['cursor'];
				$id = $next['id'];
				$buffer = $next['nextBatch'];
				$position = 0;
			}
			$document = $buffer[$position];
			$buffer[$position++] = null;
			return $document;
		};
		$close = function(bool $exhausted) use(&$id,$collection,$database) : void {
			if($id !== 0 and $this->stream->isClosed() === false){
				$cursor = $id;
				$id = 0;
				try {
					$this->command(array('killCursors'=>$collection,'cursors'=>array(new MongoDB\Int64($cursor))),$database);
				} catch(\Throwable){
				}
			}
		};
		return new Cursor($fetch,$close);
	}
	public function ping(? Cancellation $cancellation = null) : bool {
		try {
			$this->command(array('ping'=>1),'admin',$cancellation);
			return true;
		} catch(DatabaseError){
			return false;
		}
	}
	public function getDatabase() : string {
		return is_null($this->config->database) ? 'test' : $this->config->database;
	}
	public function getServer() : array {
		return $this->server;
	}
	public function getLimit(string $name,int $default) : int {
		$this->ready();
		return intval($this->server[$name] ?? $default);
	}
	public function isAlive() : bool {
		return $this->stream->isAlive();
	}
	public function isClosed() : bool {
		return $this->closed or $this->stream->isClosed();
	}
	public function isIdle() : bool {
		return $this->stream->isClosed() === false;
	}
	public function close() : void {
		$this->closed = true;
		$this->fail(new ConnectionError('The connection is closed'));
	}
	public function getConfig() : Config {
		return $this->config;
	}
	private function ready() : void {
		if($this->reading or $this->stream->isAlive()){
			return;
		}
		$lock = $this->mutex->acquire();
		try {
			if($this->stream->isAlive() === false){
				if($this->closed){
					throw new ConnectionError('The connection is closed');
				}
				$this->establish();
			}
		} finally {
			$lock->release();
		}
	}
	private function establish() : void {
		$this->fail(new ConnectionError('The connection was lost'));
		$this->stream->connect();
		try {
			$config = $this->config;
			if(is_null($config->tls) === false){
				$this->stream->encrypt();
			}
			$source = strval($config->option('authSource',is_null($config->database) ? 'admin' : $config->database));
			$hello = array(
				'hello'=>1,
				'client'=>array(
					'driver'=>array('name'=>'asyncio','version'=>'1.0'),
					'os'=>array('type'=>PHP_OS_FAMILY),
					'platform'=>'PHP '.PHP_VERSION.chr(32).Loop::name()
				)
			);
			if(is_null($config->username) === false){
				$hello['saslSupportedMechs'] = $source.chr(46).$config->username;
			}
			$application = $config->option('appName');
			if(is_string($application)){
				$hello['client']['application'] = array('name'=>$application);
			}
			try {
				$this->server = $this->exchange($hello,'admin');
			} catch(QueryError $error){
				unset($hello['hello']);
				$this->server = $this->exchange(array_merge(array('isMaster'=>1),$hello),'admin');
			}
			if(intval($this->server['maxWireVersion'] ?? 0) < 6){
				throw new UnsupportedError('The server is older than MongoDB 3.6 and does not support OP_MSG');
			}
			if(is_null($config->username) === false){
				$mechanisms = $this->server['saslSupportedMechs'] ?? array('SCRAM-SHA-1');
				$mechanism = strval($config->option('authMechanism',in_array('SCRAM-SHA-256',$mechanisms,true) ? 'SCRAM-SHA-256' : 'SCRAM-SHA-1'));
				$password = strval($config->password);
				$scram = match($mechanism){
					'SCRAM-SHA-256' => new Scram('sha256',$config->username,Scram::prepare($password)),
					'SCRAM-SHA-1' => new Scram('sha1',$config->username,md5($config->username.':mongo:'.$password)),
					default => throw new UnsupportedError('The authentication mechanism '.$mechanism.' is not supported')
				};
				try {
					$reply = $this->exchange(array('saslStart'=>1,'mechanism'=>$mechanism,'payload'=>new Binary($scram->first()),'autoAuthorize'=>1,'options'=>array('skipEmptyExchange'=>true)),$source);
					$reply = $this->exchange(array('saslContinue'=>1,'conversationId'=>$reply['conversationId'],'payload'=>new Binary($scram->final(strval($reply['payload'])))),$source);
					$scram->verify(strval($reply['payload']));
					while(empty($reply['done'])){
						$reply = $this->exchange(array('saslContinue'=>1,'conversationId'=>$reply['conversationId'],'payload'=>new Binary(strval(null))),$source);
					}
				} catch(QueryError $error){
					throw new AuthenticationError($error->getMessage(),$error->getCode(),$error);
				}
			}
		} catch(\Throwable $error){
			$this->stream->close();
			throw $error;
		}
	}
	private function exchange(array $command,string $database) : array {
		$command['$db'] = $database;
		$id = $this->request = ($this->request + 1) & 0x7fffffff;
		$this->stream->write(self::message($id,$command));
		list($response,$reply) = $this->receive();
		if($response !== $id){
			throw new ProtocolError('The reply does not belong to the request');
		}
		return self::check($reply);
	}
	private function reader() : void {
		try {
			while(empty($this->pending) === false){
				list($id,$reply) = $this->receive();
				if(array_key_exists($id,$this->pending)){
					$deferred = $this->pending[$id];
					unset($this->pending[$id]);
					$deferred->complete($reply);
				}
			}
			$this->reading = false;
		} catch(\Throwable $error){
			$this->reading = false;
			$this->fail($error instanceof DatabaseError ? $error : new ConnectionError($error->getMessage(),0,$error));
		}
	}
	private function receive() : array {
		$header = unpack('Vlength/Vrequest/Vresponse/Vcode',$this->stream->read(16));
		if($header['length'] < 21){
			throw $this->stream->fail(new ProtocolError('Malformed message from the server'));
		}
		$body = $this->stream->read($header['length'] - 16);
		if($header['code'] !== self::OP_MSG){
			throw $this->stream->fail(new ProtocolError('Unsupported opcode '.$header['code'].' from the server'));
		}
		$flags = unpack('V',$body)[1];
		$end = strlen($body) - ($flags & 1 ? 4 : 0);
		$offset = 4;
		$reply = null;
		while($offset < $end){
			$kind = ord($body[$offset++]);
			if($kind === 0){
				$document = Bson::decode($body,$offset);
				$reply ??= $document;
			} else if($kind === 1){
				$size = unpack('V',$body,$offset)[1];
				$stop = $offset + $size;
				$terminator = intval(strpos($body,chr(0),$offset + 4));
				$name = substr($body,$offset + 4,$terminator - $offset - 4);
				$offset = $terminator + 1;
				$documents = array();
				while($offset < $stop){
					$documents []= Bson::decode($body,$offset);
				}
				$reply ??= array();
				$reply[$name] = $documents;
			} else {
				throw $this->stream->fail(new ProtocolError('Unknown section kind '.$kind));
			}
		}
		if(is_null($reply)){
			throw $this->stream->fail(new ProtocolError('The message has no body'));
		}
		return array($header['response'],$reply);
	}
	private function fail(\Throwable $error) : void {
		$this->stream->close();
		$pending = $this->pending;
		$this->pending = array();
		foreach($pending as $deferred){
			$deferred->error($error);
		}
	}
	private static function check(array $reply) : array {
		if(empty($reply['ok'])){
			throw new QueryError(strval($reply['errmsg'] ?? 'The command failed'),intval($reply['code'] ?? 0),isset($reply['codeName']) ? strval($reply['codeName']) : null,null,$reply);
		}
		if(empty($reply['writeErrors']) === false){
			$first = $reply['writeErrors'][0];
			throw new QueryError(strval($first['errmsg'] ?? 'The write failed'),intval($first['code'] ?? 0),isset($first['codeName']) ? strval($first['codeName']) : null,null,$reply);
		}
		if(isset($reply['writeConcernError'])){
			$failure = $reply['writeConcernError'];
			throw new QueryError(strval($failure['errmsg'] ?? 'The write concern failed'),intval($failure['code'] ?? 0),isset($failure['codeName']) ? strval($failure['codeName']) : null,null,$reply);
		}
		return $reply;
	}
	private static function message(int $id,array $command) : string {
		$sequence = strval(null);
		$name = strval(array_key_first($command));
		if(array_key_exists($name,self::SEQUENCES) and isset($command[self::SEQUENCES[$name]]) and is_array($command[self::SEQUENCES[$name]])){
			$field = self::SEQUENCES[$name];
			$documents = strval(null);
			foreach($command[$field] as $document){
				$documents .= is_string($document) ? $document : Bson::encode($document);
			}
			unset($command[$field]);
			$sequence = chr(1).pack('V',strlen($documents) + strlen($field) + 5).$field.chr(0).$documents;
		}
		$body = pack('V',0).chr(0).Bson::encode($command).$sequence;
		return pack('V4',strlen($body) + 16,$id,0,self::OP_MSG).$body;
	}
	public function __destruct(){
		$this->stream->close();
	}
}

?>