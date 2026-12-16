<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Database\Scram;

use Tak\Asyncio\Messaging\MessagingError;

use Tak\Asyncio\Errors\ClosedError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Socket\connector;

final class Broker {
	public const int PRODUCE = 0;
	public const int FETCH = 1;
	public const int LIST_OFFSETS = 2;
	public const int METADATA = 3;
	public const int OFFSET_COMMIT = 8;
	public const int OFFSET_FETCH = 9;
	public const int FIND_COORDINATOR = 10;
	public const int JOIN_GROUP = 11;
	public const int HEARTBEAT = 12;
	public const int LEAVE_GROUP = 13;
	public const int SYNC_GROUP = 14;
	public const int SASL_HANDSHAKE = 17;
	public const int API_VERSIONS = 18;
	public const int CREATE_TOPICS = 19;
	public const int DELETE_TOPICS = 20;
	public const int SASL_AUTHENTICATE = 36;

	public const array VERSIONS = array(self::PRODUCE=>3,self::FETCH=>4,self::LIST_OFFSETS=>1,self::METADATA=>4,self::OFFSET_COMMIT=>2,self::OFFSET_FETCH=>1,self::FIND_COORDINATOR=>1,self::JOIN_GROUP=>2,self::HEARTBEAT=>1,self::LEAVE_GROUP=>1,self::SYNC_GROUP=>1,self::CREATE_TOPICS=>2,self::DELETE_TOPICS=>1);

	private ? Connection $connection = null;
	private array $pending = array();
	private array $versions = array();
	private int $correlation = 0;
	private int $requests = 0;
	private bool $closed = false;
	private Mutex $lock;

	public function __construct(public readonly int $id,public readonly string $host,public readonly int $port,private array $options){
		$this->lock = new Mutex();
	}
	public function request(int $key,string $body,float $timeout = 0) : Buffer {
		$connection = $this->connect();
		$id = ++$this->correlation & 0x7fffffff;
		$slot = new \stdClass();
		$slot->done = false;
		$slot->value = $slot->error = null;
		$slot->waiter = new Waiters();
		$this->pending[$id] = $slot;
		$this->requests++;
		try {
			$connection->write(self::frame($key,self::VERSIONS[$key],$id,$this->options['clientId'],$body));
			if($slot->done === false){
				$slot->waiter->wait($timeout > 0 ? $timeout : $this->options['timeout']);
			}
		} catch(\Throwable $error){
			if($slot->done === false and $error instanceof ClosedError){
				throw new MessagingError('The connection to the broker '.$this->host.chr(58).$this->port.' was lost',13,$error,true);
			}
			throw $error;
		} finally {
			unset($this->pending[$id]);
		}
		if(is_null($slot->error) === false){
			throw $slot->error;
		}
		return $slot->value;
	}
	public function isConnected() : bool {
		return is_null($this->connection) === false and $this->connection->isClosed() === false;
	}
	public function getRequestCount() : int {
		return $this->requests;
	}
	public function getVersions() : array {
		return $this->versions;
	}
	public function close() : void {
		$this->closed = true;
		$this->drop(new ClosedError('The client was closed'));
	}
	public static function frame(int $key,int $version,int $correlation,? string $clientId,string $body) : string {
		$payload = Buffer::int16($key).Buffer::int16($version).Buffer::int32($correlation).Buffer::string($clientId).$body;
		return Buffer::int32(strlen($payload)).$payload;
	}
	private function connect() : Connection {
		if($this->closed){
			throw new ClosedError('The client is closed');
		}
		if($this->isConnected()){
			return $this->connection;
		}
		$permit = $this->lock->acquire();
		try {
			if($this->isConnected()){
				return $this->connection;
			}
			$timeout = $this->options['connectTimeout'];
			$tls = $this->options['secure'] ? ($this->options['tls'] ?? new TlsContext()) : null;
			try {
				$socket = ($this->options['connector'] ?? connector())->connect($this->host,$this->port,$tls,null,$timeout);
			} catch(\Throwable $error){
				throw new MessagingError('Could not connect to the broker '.$this->host.chr(58).$this->port.' : '.$error->getMessage(),13,$error,true);
			}
			$connection = new Connection($socket,-1,1 << 30);
			try {
				$versions = $this->call($connection,self::API_VERSIONS,0,strval(null),$timeout);
				$code = $versions->readInt16();
				if($code !== 0){
					throw new MessagingError('The broker refused the version handshake with the code '.$code,$code);
				}
				$this->versions = array_column($versions->readList(static fn(Buffer $entry) : array => array($entry->readInt16(),array($entry->readInt16(),$entry->readInt16()))),1,0);
				foreach(self::VERSIONS as $key => $version){
					list($minimum,$maximum) = $this->versions[$key] ?? array(0,-1);
					if($version < $minimum or $version > $maximum){
						throw new MessagingError('The broker does not support the request '.$key.' at the version '.$version.' , it supports '.$minimum.' to '.$maximum,35);
					}
				}
				is_null($this->options['user']) || $this->authenticate($connection,$timeout);
			} catch(\Throwable $error){
				$connection->close();
				if($error instanceof MessagingError){
					throw $error;
				}
				throw new MessagingError('The handshake with the broker '.$this->host.chr(58).$this->port.' failed : '.$error->getMessage(),13,$error,true);
			}
			$this->connection = $connection;
			async($this->read(...),$connection)->ignore();
			return $connection;
		} finally {
			$permit->release();
		}
	}
	private function authenticate(Connection $connection,float $timeout) : void {
		$mechanism = strtoupper($this->options['mechanism']);
		$handshake = $this->call($connection,self::SASL_HANDSHAKE,1,Buffer::string($mechanism),$timeout);
		$code = $handshake->readInt16();
		if($code !== 0){
			throw new MessagingError('The broker does not offer the mechanism '.$mechanism.' , it offers '.implode(' , ',$handshake->readList(static fn(Buffer $entry) : string => strval($entry->readString()))),$code);
		}
		$exchange = function(string $message) use($connection,$timeout) : string {
			$reply = $this->call($connection,self::SASL_AUTHENTICATE,0,Buffer::bytes($message),$timeout);
			$code = $reply->readInt16();
			$text = $reply->readString();
			if($code !== 0){
				throw new MessagingError('The broker refused the credentials'.(is_null($text) ? strval(null) : ' : '.$text),$code);
			}
			return strval($reply->readBytes());
		};
		if($mechanism === 'PLAIN'){
			$exchange(chr(0).$this->options['user'].chr(0).$this->options['password']);
		} else if($mechanism === 'SCRAM-SHA-256' or $mechanism === 'SCRAM-SHA-512'){
			$scram = new Scram($mechanism === 'SCRAM-SHA-256' ? 'sha256' : 'sha512',strval($this->options['user']),Scram::prepare(strval($this->options['password'])));
			try {
				$scram->verify($exchange($scram->final($exchange($scram->first()))));
			} catch(MessagingError $error){
				throw $error;
			} catch(\Throwable $error){
				throw new MessagingError('The broker refused the credentials : '.$error->getMessage(),58,$error);
			}
		} else {
			throw new MessagingError('The mechanism '.$mechanism.' is not supported , use PLAIN , SCRAM-SHA-256 or SCRAM-SHA-512');
		}
	}
	private function call(Connection $connection,int $key,int $version,string $body,float $timeout) : Buffer {
		$id = ++$this->correlation & 0x7fffffff;
		$connection->write(self::frame($key,$version,$id,$this->options['clientId'],$body),$timeout);
		$size = unpack('N',$connection->read(4,$timeout))[1];
		$reply = new Buffer($connection->read($size,$timeout));
		if($reply->readInt32() !== $id){
			throw new MessagingError('The broker answered another request',0,null,true);
		}
		return $reply;
	}
	private function read(Connection $connection) : void {
		try {
			while(true){
				if($connection->buffered() === 0 and $connection->fill() === false){
					throw new ClosedError('The broker closed the connection');
				}
				$size = unpack('N',$connection->read(4))[1];
				$reply = new Buffer($connection->read($size));
				$slot = $this->pending[$reply->readInt32()] ?? null;
				if(is_null($slot) === false){
					$slot->done = true;
					$slot->value = $reply;
					$slot->waiter->wakeAll();
				}
			}
		} catch(\Throwable $error){
			if($this->connection === $connection){
				$this->drop($error);
			} else {
				$connection->close();
			}
		}
	}
	private function drop(\Throwable $error) : void {
		$connection = $this->connection;
		$this->connection = null;
		$connection?->close();
		$failure = $error instanceof MessagingError ? $error : new MessagingError('The connection to the broker '.$this->host.chr(58).$this->port.' was lost : '.$error->getMessage(),13,$error,true);
		foreach($this->pending as $slot){
			if($slot->done === false){
				$slot->done = true;
				$slot->error = $failure;
				$slot->waiter->wakeAll();
			}
		}
	}
}

?>