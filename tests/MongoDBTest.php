<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Database\MongoDB;

use Tak\Asyncio\Database\Scram;

use Tak\Asyncio\Database\MongoDB\Bson;

use Tak\Asyncio\Database\MongoDB\ObjectId;

use Tak\Asyncio\Database\MongoDB\Binary;

use Tak\Asyncio\Database\MongoDB\Int64;

use Tak\Asyncio\Database\MongoDB\UTCDateTime;

use Tak\Asyncio\Database\MongoDB\Timestamp;

use Tak\Asyncio\Database\MongoDB\Regex;

use Tak\Asyncio\Database\MongoDB\Decimal128;

use Tak\Asyncio\Database\MongoDB\MinKey;

use Tak\Asyncio\Database\MongoDB\MaxKey;

use Tak\Asyncio\Database\MongoDB\Code;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

final class Mongod {
	public array $data = array();
	public array $cursors = array();
	public array $commands = array();
	public array $raw = array();
	public int $killed = 0;
	public int $connections = 0;
	public readonly int $port;

	public function __construct(public array $users = array(),public int $chunk = 0,public int $batch = 100000,public bool $legacy = false,public bool $tamper = false){
		$this->port = serve($this->client(...));
	}
	public function dsn(? string $user = null,string $options = '') : string {
		return 'mongodb://'.(is_null($user) ? strval(null) : $user.chr(58).$this->users[$user].chr(64)).'127.0.0.1:'.$this->port.'/asyncio'.$options;
	}
	private function client(StreamSocket $client) : void {
		$this->connections++;
		$buffer = strval(null);
		$session = new \stdClass;
		$session->authenticated = empty($this->users);
		$counter = 0;
		while(true){
			while(strlen($buffer) < 16 or strlen($buffer) < unpack('V',$buffer)[1]){
				$data = $client->read();
				if(is_string($data) === false or $data === strval(null)){
					return;
				}
				$buffer .= $data;
			}
			$length = unpack('V',$buffer)[1];
			$message = substr($buffer,0,$length);
			$buffer = substr($buffer,$length);
			$request = unpack('V',$message,4)[1];
			$offset = 21;
			$command = Bson::decode($message,$offset);
			while($offset < $length){
				$stop = $offset + 1 + unpack('V',$message,$offset + 1)[1];
				$end = strpos($message,chr(0),$offset + 5);
				$field = substr($message,$offset + 5,$end - $offset - 5);
				$offset = $end + 1;
				$command[$field] = array();
				while($offset < $stop){
					$command[$field] []= Bson::decode($message,$offset);
				}
			}
			$this->commands []= $command;
			$this->raw []= $message;
			async(function() use($client,$command,$message,$request,$session,&$counter) : void {
				try {
					$reply = $this->handle($command,$message,$session);
				} catch(\Throwable $error){
					$client->close();
					return;
				}
				$body = pack('V',0).chr(0).Bson::encode($reply);
				$data = pack('V4',strlen($body) + 16,++$counter,$request,2013).$body;
				foreach($this->chunk > 0 ? str_split($data,$this->chunk) : array($data) as $piece){
					$client->write($piece);
					$this->chunk > 0 and delay(0.0002);
				}
			});
		}
	}
	private function &collection(array $command) : array {
		$name = strval(reset($command));
		$this->data[$command['$db']][$name] ??= array();
		return $this->data[$command['$db']][$name];
	}
	private static function failure(string $message,int $code,string $name) : array {
		return array('ok'=>0.0,'errmsg'=>$message,'code'=>$code,'codeName'=>$name);
	}
	private static function equal(mixed $a,mixed $b) : bool {
		return (is_object($a) or is_object($b)) ? serialize($a) === serialize($b) : $a == $b;
	}
	private static function matches(array $document,array $filter) : bool {
		foreach($filter as $key => $condition){
			$value = $document[$key] ?? null;
			if(is_array($condition) and str_starts_with(strval(array_key_first($condition)),chr(36))){
				foreach($condition as $operator => $operand){
					$passed = match($operator){
						'$gt' => is_object($value) === false and $value > $operand,
						'$gte' => is_object($value) === false and $value >= $operand,
						'$lt' => is_object($value) === false and $value < $operand,
						'$lte' => is_object($value) === false and $value <= $operand,
						'$ne' => self::equal($value,$operand) === false,
						'$in' => boolval(array_filter($operand,static fn(mixed $item) : bool => self::equal($value,$item))),
						'$exists' => array_key_exists($key,$document) === boolval($operand)
					};
					if($passed === false){
						return false;
					}
				}
			} else if(self::equal($value,$condition) === false){
				return false;
			}
		}
		return true;
	}
	private static function apply(array $document,array $update) : array {
		if(str_starts_with(strval(array_key_first($update)),chr(36)) === false){
			return array('_id'=>$document['_id']) + $update;
		}
		foreach($update['$set'] ?? array() as $key => $value){
			$document[$key] = $value;
		}
		foreach($update['$inc'] ?? array() as $key => $value){
			$document[$key] = ($document[$key] ?? 0) + $value;
		}
		foreach($update['$unset'] ?? array() as $key => $value){
			unset($document[$key]);
		}
		return $document;
	}
	private function batch(array $documents,array $command,int $size) : array {
		$first = array_splice($documents,0,$size);
		$id = 0;
		if($documents and empty($command['singleBatch'])){
			$id = (count($this->cursors) + 1) + (1 << 40);
			$this->cursors[$id] = $documents;
		}
		return array('cursor'=>array('firstBatch'=>$first,'id'=>new Int64($id),'ns'=>$command['$db'].chr(46).strval(reset($command))),'ok'=>1.0);
	}
	private function handle(array $command,string $message,object $session) : array {
		$name = strval(array_key_first($command));
		switch($name){
			case 'hello':
			case 'isMaster':
				if($name === 'hello' and $this->legacy){
					return self::failure('no such command: \'hello\'',59,'CommandNotFound');
				}
				$reply = array('isWritablePrimary'=>true,'maxBsonObjectSize'=>16777216,'maxMessageSizeBytes'=>48000000,'maxWriteBatchSize'=>$this->batch,'minWireVersion'=>0,'maxWireVersion'=>17,'ok'=>1.0);
				if(isset($command['saslSupportedMechs'])){
					$reply['saslSupportedMechs'] = array('SCRAM-SHA-1','SCRAM-SHA-256');
				}
				return $reply;
			case 'saslStart':
				preg_match('/n=([^,]*),r=([^,]*)/',strval($command['payload']),$match);
				$session->algorithm = $command['mechanism'] === 'SCRAM-SHA-256' ? 'sha256' : 'sha1';
				$session->user = $match[1];
				$session->salt = random_bytes(16);
				$session->bare = 'n='.$match[1].',r='.$match[2];
				$session->first = 'r='.$match[2].base64_encode(random_bytes(12)).',s='.base64_encode($session->salt).',i=4096';
				return array('conversationId'=>1,'done'=>false,'payload'=>new Binary($session->first),'ok'=>1.0);
			case 'saslContinue':
				if(isset($session->signature) and strval($command['payload']) === strval(null)){
					return array('conversationId'=>1,'done'=>true,'payload'=>new Binary(strval(null)),'ok'=>1.0);
				}
				preg_match('/^(c=biws,r=[^,]*),p=(.*)$/',strval($command['payload']),$match);
				$password = $this->users[$session->user] ?? strval(null);
				$password = $session->algorithm === 'sha1' ? md5($session->user.':mongo:'.$password) : $password;
				$salted = hash_pbkdf2($session->algorithm,$password,$session->salt,4096,0,true);
				$stored = hash($session->algorithm,hash_hmac($session->algorithm,'Client Key',$salted,true),true);
				$auth = $session->bare.chr(44).$session->first.chr(44).$match[1];
				$key = base64_decode($match[2]) ^ hash_hmac($session->algorithm,$auth,$stored,true);
				if(array_key_exists($session->user,$this->users) === false or hash_equals($stored,hash($session->algorithm,$key,true)) === false){
					return self::failure('Authentication failed.',18,'AuthenticationFailed');
				}
				$session->authenticated = true;
				$session->signature = hash_hmac($session->algorithm,$auth,hash_hmac($session->algorithm,'Server Key',$salted,true),true);
				return array('conversationId'=>1,'done'=>true,'payload'=>new Binary('v='.base64_encode($this->tamper ? strrev($session->signature) : $session->signature)),'ok'=>1.0);
		}
		if($session->authenticated === false){
			return self::failure('command '.$name.' requires authentication',13,'Unauthorized');
		}
		switch($name){
			case 'ping':
				return array('ok'=>1.0);
			case 'asyncioSleep':
				delay($command['asyncioSleep'] / 1000);
				return array('slept'=>$command['asyncioSleep'],'ok'=>1.0);
			case 'asyncioDrop':
				throw new \RuntimeException('drop');
			case 'insert':
				$collection = &$this->collection($command);
				$errors = array();
				$inserted = 0;
				foreach($command['documents'] as $index => $document){
					$key = serialize($document['_id']);
					if(array_key_exists($key,$collection)){
						$errors []= array('index'=>$index,'code'=>11000,'errmsg'=>'E11000 duplicate key error collection');
						if($command['ordered'] ?? true){
							break;
						}
					} else {
						$collection[$key] = $document;
						$inserted++;
					}
				}
				return array('n'=>$inserted,'ok'=>1.0) + ($errors ? array('writeErrors'=>$errors) : array());
			case 'find':
				$documents = array_values(array_filter($this->collection($command),fn(array $document) : bool => self::matches($document,$command['filter'] ?? array())));
				foreach(array_reverse($command['sort'] ?? array(),true) as $key => $direction){
					usort($documents,static fn(array $a,array $b) : int => (($a[$key] ?? null) <=> ($b[$key] ?? null)) * $direction);
				}
				$documents = array_slice($documents,$command['skip'] ?? 0,empty($command['limit']) ? null : $command['limit']);
				if(isset($command['projection'])){
					$keys = array_keys(array_filter($command['projection'])) ?: null;
					$documents = array_map(static fn(array $document) : array => is_null($keys) ? $document : array_intersect_key($document,array_flip(array_merge(array('_id'),$keys))),$documents);
				}
				return $this->batch($documents,$command,$command['batchSize'] ?? 101);
			case 'getMore':
				if(str_contains($message,chr(0x12).'getMore'.chr(0)) === false){
					return self::failure('BSON field \'getMore\' is the wrong type \'int\', expected type \'long\'',14,'TypeMismatch');
				}
				$id = $command['getMore'];
				if(array_key_exists($id,$this->cursors) === false){
					return self::failure('cursor id '.$id.' not found',43,'CursorNotFound');
				}
				$next = array_splice($this->cursors[$id],0,$command['batchSize'] ?? 101);
				$left = empty($this->cursors[$id]) === false;
				if($left === false){
					unset($this->cursors[$id]);
				}
				return array('cursor'=>array('nextBatch'=>$next,'id'=>new Int64($left ? $id : 0),'ns'=>$command['$db'].chr(46).$command['collection']),'ok'=>1.0);
			case 'killCursors':
				foreach($command['cursors'] as $id){
					$this->killed += intval(array_key_exists($id,$this->cursors));
					unset($this->cursors[$id]);
				}
				return array('cursorsKilled'=>$command['cursors'],'ok'=>1.0);
			case 'update':
				$collection = &$this->collection($command);
				$matched = 0;
				$modified = 0;
				$upserted = array();
				foreach($command['updates'] as $index => $statement){
					$found = false;
					foreach($collection as $key => $document){
						if(self::matches($document,$statement['q'])){
							$found = true;
							$matched++;
							$changed = self::apply($document,$statement['u']);
							$modified += intval($changed != $document);
							$collection[$key] = $changed;
							if(empty($statement['multi'])){
								break;
							}
						}
					}
					if($found === false and empty($statement['upsert']) === false){
						$base = array_filter($statement['q'],static fn(mixed $value) : bool => is_array($value) === false);
						$document = self::apply(array('_id'=>$base['_id'] ?? new ObjectId) + $base,$statement['u']);
						$collection[serialize($document['_id'])] = $document;
						$upserted []= array('index'=>$index,'_id'=>$document['_id']);
					}
				}
				return array('n'=>$matched + count($upserted),'nModified'=>$modified,'ok'=>1.0) + ($upserted ? array('upserted'=>$upserted) : array());
			case 'delete':
				$collection = &$this->collection($command);
				$deleted = 0;
				foreach($command['deletes'] as $statement){
					foreach($collection as $key => $document){
						if(self::matches($document,$statement['q'])){
							unset($collection[$key]);
							$deleted++;
							if($statement['limit'] === 1){
								break;
							}
						}
					}
				}
				return array('n'=>$deleted,'ok'=>1.0);
			case 'count':
				return array('n'=>count(array_filter($this->collection($command),fn(array $document) : bool => self::matches($document,$command['query'] ?? array()))),'ok'=>1.0);
			case 'aggregate':
				$documents = array_values($this->collection($command));
				foreach($command['pipeline'] as $stage){
					if(isset($stage['$match'])){
						$documents = array_values(array_filter($documents,fn(array $document) : bool => self::matches($document,$stage['$match'])));
					} else if(isset($stage['$group'])){
						$documents = $documents ? array(array('_id'=>1,'n'=>count($documents))) : array();
					} else if(isset($stage['$limit'])){
						$documents = array_slice($documents,0,$stage['$limit']);
					}
				}
				return $this->batch($documents,$command,$command['cursor']['batchSize'] ?? 101);
			case 'distinct':
				$values = array_column(array_filter($this->collection($command),fn(array $document) : bool => self::matches($document,$command['query'] ?? array())),$command['key']);
				return array('values'=>array_values(array_unique($values,SORT_REGULAR)),'ok'=>1.0);
			case 'findAndModify':
				$collection = &$this->collection($command);
				foreach($collection as $key => $document){
					if(self::matches($document,$command['query'])){
						if(empty($command['remove']) === false){
							unset($collection[$key]);
							return array('value'=>$document,'ok'=>1.0);
						}
						$collection[$key] = self::apply($document,$command['update']);
						return array('value'=>empty($command['new']) ? $document : $collection[$key],'ok'=>1.0);
					}
				}
				return array('value'=>null,'ok'=>1.0);
			case 'createIndexes':
				$this->data[$command['$db']][chr(0).$command['createIndexes']] = array_merge($this->data[$command['$db']][chr(0).$command['createIndexes']] ?? array(),$command['indexes']);
				return array('numIndexesAfter'=>2,'ok'=>1.0);
			case 'listIndexes':
				return $this->batch(array_merge(array(array('v'=>2,'key'=>array('_id'=>1),'name'=>'_id_')),$this->data[$command['$db']][chr(0).$command['listIndexes']] ?? array()),$command,101);
			case 'dropIndexes':
				unset($this->data[$command['$db']][chr(0).$command['dropIndexes']]);
				return array('ok'=>1.0);
			case 'drop':
				if(isset($this->data[$command['$db']][$command['drop']]) === false){
					return self::failure('ns not found',26,'NamespaceNotFound');
				}
				unset($this->data[$command['$db']][$command['drop']]);
				return array('ok'=>1.0);
			case 'dropDatabase':
				unset($this->data[$command['$db']]);
				return array('ok'=>1.0);
			case 'listDatabases':
				return array('databases'=>array_map(static fn(string $name) : array => array('name'=>$name),array_keys($this->data)),'ok'=>1.0);
			case 'listCollections':
				$names = array_values(array_filter(array_map(strval(...),array_keys($this->data[$command['$db']] ?? array())),static fn(string $name) : bool => $name[0] !== chr(0)));
				return $this->batch(array_map(static fn(string $name) : array => array('name'=>$name,'type'=>'collection'),$names),array('listCollections'=>'$cmd.listCollections') + $command,101);
			default:
				return self::failure('no such command: \''.$name.'\'',59,'CommandNotFound');
		}
	}
}

function mongo(string $target,string $collection) : array {
	if($target === 'mock'){
		$server = new Mongod;
		$client = new MongoDB($server->dsn());
	} else {
		$server = null;
		$client = new MongoDB(Suite::dsn('mongodb'));
	}
	$client->collection($collection)->drop();
	return array($client,$client->collection($collection),$server);
}

test('scram : matches the RFC 5802 and RFC 7677 exchanges',function() : void {
	$scram = new Scram('sha1','user','pencil','fyko+d2lbbFgONRv9qkxdawL');
	same('n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL',$scram->first());
	same('c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts=',$scram->final('r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096'));
	$scram->verify('v=rmF9pqV8S7suAoZWja4dJRkFsKQ=');
	throws(AuthenticationError::class,fn() => $scram->verify('v=rmF9pqV8S7suAoZWja4dJRkFsKq='));
	throws(AuthenticationError::class,fn() => $scram->verify('e=invalid-proof'),'invalid-proof');
	$scram = new Scram('sha256','user','pencil','rOprNGfwEbeRWgbNEkqO');
	same('n,,n=user,r=rOprNGfwEbeRWgbNEkqO',$scram->first());
	same('c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=',$scram->final('r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096'));
	$scram->verify('v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=');
	throws(AuthenticationError::class,fn() : string => (new Scram('sha256','user','pencil','abc'))->final('r=other,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096'));
	throws(AuthenticationError::class,fn() : string => (new Scram('sha256','user','pencil','abc'))->final('r=abc,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096'));
	same('n,,n=a=3Db=2Cc,r=x',(new Scram('sha256','a=b,c','p','x'))->first());
});

test('bson : encodes and decodes like the reference implementation',function() : void {
	$golden = '6001000002737472696e67000700000068c3a96c6c6f0010696e74333200fbffffff12696e74363400000000000001000012666f7263656400070000000000000001646f75626c6500000000000000f83f087472756500010a6e756c6c00046172726179003b000000103000010000000231000400000074776f00043200100000000130000000000000000840000333000e000000026b00020000007600000003646f63001400000010610001000000036200050000000000076f696400507f1f77bcf86cd7994390110562696e0003000000000001ff0575756964001000000004000102030405060708090a0b0c0d0e0f096461746500ab7c4ff78d010000117473000700000000f153650b7265676578005e612e2a7a2400696d0013646563000f000000000000000000000000003e30ff6d696e007f6d6178000d636f6465000d00000066756e6374696f6e28297b7d0004656d70747900050000000000';
	$document = array(
		'string'=>'héllo','int32'=>-5,'int64'=>1 << 40,'forced'=>new Int64(7),'double'=>1.5,'true'=>true,'null'=>null,
		'array'=>array(1,'two',array(3.0),array('k'=>'v')),'doc'=>array('a'=>1,'b'=>new \stdClass),
		'oid'=>new ObjectId('507f1f77bcf86cd799439011'),'bin'=>new Binary(chr(0).chr(1).chr(255)),'uuid'=>new Binary(implode(array_map(chr(...),range(0,15))),Binary::UUID),
		'date'=>new \DateTimeImmutable('2024-02-29 23:59:58.123 UTC'),'ts'=>new Timestamp(7,1700000000),'regex'=>new Regex('^a.*z$','mi'),
		'dec'=>new Decimal128(hex2bin('0f000000000000000000000000003e30')),'min'=>new MinKey,'max'=>new MaxKey,'code'=>new Code('function(){}'),'empty'=>array()
	);
	same($golden,bin2hex(Bson::encode($document)));
	$decoded = Bson::decode(hex2bin($golden));
	same(array('héllo',-5,1 << 40,7,1.5,true,null),array_slice(array_values($decoded),0,7));
	same(array(1,'two',array(3.0),array('k'=>'v')),$decoded['array']);
	same(array('a'=>1,'b'=>array()),$decoded['doc']);
	same('507f1f77bcf86cd799439011',strval($decoded['oid']));
	same(array(chr(0).chr(1).chr(255),0,Binary::UUID),array($decoded['bin']->data,$decoded['bin']->subtype,$decoded['uuid']->subtype));
	same(1709251198123,$decoded['date']->milliseconds);
	same('2024-02-29 23:59:58.123000',$decoded['date']->toDateTime()->format('Y-m-d H:i:s.u'));
	same(array(7,1700000000),array($decoded['ts']->increment,$decoded['ts']->seconds));
	same(array('^a.*z$','im'),array($decoded['regex']->pattern,$decoded['regex']->flags));
	truthy($decoded['min'] instanceof MinKey and $decoded['max'] instanceof MaxKey and $decoded['dec'] instanceof Decimal128);
	same('function(){}',$decoded['code']->code);
	same($golden,bin2hex(Bson::encode(array_replace($decoded,array('forced'=>new Int64(7),'doc'=>array('a'=>1,'b'=>new \stdClass))))));
	same('160000000268656c6c6f0006000000776f726c640000',bin2hex(Bson::encode(array('hello'=>'world'))));
	same(array('min'=>-2147483648,'max'=>2147483647,'over'=>2147483648,'low'=>PHP_INT_MIN),Bson::decode(Bson::encode(array('min'=>-2147483648,'max'=>2147483647,'over'=>2147483648,'low'=>PHP_INT_MIN))));
	$id = new ObjectId;
	truthy(abs($id->getTimestamp() - time()) < 5 and strlen(strval($id)) === 24 and strval(new ObjectId) !== strval($id));
	throws(\InvalidArgumentException::class,fn() : object => new ObjectId('short'));
	throws(\InvalidArgumentException::class,fn() : string => Bson::encode(array('a'.chr(0).'b'=>1)));
	throws(ProtocolError::class,fn() : array => Bson::decode(substr(hex2bin($golden),0,100)));
	throws(ProtocolError::class,fn() : array => Bson::decode(hex2bin('0c0000007f6100010000000000')));
	throws(ProtocolError::class,fn() : array => Bson::decode(hex2bin('1000000002610005000000616200')));
});

test('mongodb : frames OP_MSG like the reference implementation',function() : void {
	$server = new Mongod;
	$client = new MongoDB(str_replace('/asyncio','/app',$server->dsn()));
	$client->users->find(array('age'=>array('$gt'=>18)),array('limit'=>2))->all();
	$client->users->insertMany(array(array('_id'=>1,'n'=>'a'),array('_id'=>2,'n'=>'b')));
	$strip = static fn(string $message) : string => bin2hex(substr($message,0,4).substr($message,8));
	same($strip(hex2bin('620000002a00000000000000dd07000000000000004d0000000266696e6400060000007573657273000366696c746572001800000003616765000e0000001024677400120000000000106c696d697400020000000224646200040000006170700000')),$strip($server->raw[1]));
	same($strip(hex2bin('800000002b00000000000000dd07000000000000002e00000002696e736572740006000000757365727300086f72646572656400010224646200040000006170700000013c000000646f63756d656e74730017000000105f69640001000000026e000200000061000017000000105f69640002000000026e0002000000620000')),$strip($server->raw[2]));
	same('asyncio',$server->commands[0]['client']['driver']['name']);
	$client->close();
});

test('mongodb : authenticates with SCRAM-SHA-256 and SCRAM-SHA-1 against the mock server',function() : void {
	$server = new Mongod(array('admin'=>'s3cr=t,pass','ünï'=>'pässwörd'));
	$client = new MongoDB($server->dsn('admin'));
	truthy($client->ping());
	same('SCRAM-SHA-256',$server->commands[1]['mechanism']);
	same('asyncio.admin',$server->commands[0]['saslSupportedMechs']);
	$client->close();
	$legacy = new MongoDB($server->dsn('admin','?authMechanism=SCRAM-SHA-1&authSource=admin'));
	truthy($legacy->ping());
	same('SCRAM-SHA-1',$server->commands[5]['mechanism']);
	same('admin',$server->commands[5]['$db']);
	$legacy->close();
	$unicode = new MongoDB('mongodb://'.rawurlencode('ünï').chr(58).rawurlencode('pässwörd').'@127.0.0.1:'.$server->port.'/asyncio');
	truthy($unicode->ping());
	$unicode->close();
	foreach(array('','?authMechanism=SCRAM-SHA-1') as $options){
		$wrong = new MongoDB('mongodb://admin:wrong@127.0.0.1:'.$server->port.'/asyncio'.$options);
		same(18,throws(AuthenticationError::class,fn() : bool => $wrong->command(array('ping'=>1)) === array(),'Authentication failed')->getCode());
	}
	$anonymous = new MongoDB($server->dsn());
	same(13,throws(QueryError::class,fn() : array => $anonymous->command(array('find'=>'x')))->getCode());
	$anonymous->close();
	throws(\Throwable::class,fn() : array => (new MongoDB($server->dsn('admin','?authMechanism=PLAIN')))->command(array('ping'=>1)),'not supported');
	$old = new Mongod(array('admin'=>'secret'),legacy : true);
	$client = new MongoDB($old->dsn('admin'));
	truthy($client->ping());
	same(array('hello','isMaster'),array(array_key_first($old->commands[0]),array_key_first($old->commands[1])));
	$client->close();
	$fake = new Mongod(array('admin'=>'secret'),tamper : true);
	throws(AuthenticationError::class,fn() : array => (new MongoDB($fake->dsn('admin')))->command(array('ping'=>1)),'signature');
});

foreach(array('mock','server') as $target){
	test('mongodb ( '.$target.' ) : inserts , finds , updates and deletes documents',function() use($target) : void {
		list($client,$users) = mongo($target,'asyncio_users');
		$id = $users->insertOne(array('name'=>'ali','age'=>30,'tags'=>array('a','b'),'profile'=>array('city'=>'Tehran','zip'=>null),'joined'=>new UTCDateTime(1700000000000),'blob'=>new Binary(random_bytes(32))));
		truthy($id instanceof ObjectId);
		same(array(10,11),array_values($users->insertMany(array(array('_id'=>10,'name'=>'sara','age'=>25),array('_id'=>11,'name'=>'reza','age'=>41)))));
		$found = $users->findOne(array('_id'=>$id));
		same(array('ali',30,array('a','b'),array('city'=>'Tehran','zip'=>null)),array($found['name'],$found['age'],$found['tags'],$found['profile']));
		same(1700000000000,$found['joined']->milliseconds);
		same(32,strlen($found['blob']->data));
		same(null,$users->findOne(array('name'=>'nobody')));
		same(array('reza','ali','sara'),array_column($users->find(array(),array('sort'=>array('age'=>-1)))->all(),'name'));
		same(array('sara'),array_column($users->find(array('age'=>array('$lt'=>30)))->all(),'name'));
		same(array(array('_id'=>10,'name'=>'sara')),$users->find(array('_id'=>10),array('projection'=>array('name'=>1)))->all());
		same(array('matched'=>1,'modified'=>1,'upsertedId'=>null),$users->updateOne(array('_id'=>10),array('$set'=>array('age'=>26),'$inc'=>array('visits'=>1))));
		same(array(26,1),array_values(array_intersect_key($users->findOne(array('_id'=>10)),array('age'=>1,'visits'=>1))));
		same(array('matched'=>3,'modified'=>3),array_slice($users->updateMany(array(),array('$set'=>array('active'=>true))),0,2));
		same(array('matched'=>0,'modified'=>0,'upsertedId'=>99),$users->updateOne(array('_id'=>99),array('$set'=>array('name'=>'new')),array('upsert'=>true)));
		same(1,$users->replaceOne(array('_id'=>99),array('name'=>'replaced'))['modified']);
		same(array('_id'=>99,'name'=>'replaced'),$users->findOne(array('_id'=>99)));
		same(4,$users->countDocuments());
		same(1,$users->countDocuments(array('age'=>array('$gte'=>40))));
		same(0,$users->countDocuments(array('age'=>array('$gt'=>100))));
		same(4,$users->estimatedDocumentCount());
		$names = $users->distinct('name');
		sort($names);
		same(array('ali','replaced','reza','sara'),$names);
		same('reza',$users->findOneAndUpdate(array('_id'=>11),array('$set'=>array('name'=>'REZA')))['name']);
		same('REZA',$users->findOneAndUpdate(array('_id'=>11),array('$inc'=>array('age'=>1)),array('new'=>true))['name']);
		same(42,$users->findOneAndDelete(array('_id'=>11))['age']);
		same(null,$users->findOneAndDelete(array('_id'=>11)));
		same(1,$users->deleteOne(array('_id'=>99)));
		same(0,$users->deleteOne(array('_id'=>99)));
		$error = throws(QueryError::class,fn() : mixed => $users->insertOne(array('_id'=>10,'name'=>'dup')));
		same(11000,$error->getCode());
		same(59,throws(QueryError::class,fn() : array => $client->command(array('asyncioNoSuchCommand'=>1)))->getCode());
		same('name_1',$users->createIndex(array('name'=>1)));
		truthy(in_array('name_1',array_column($users->listIndexes(),'name'),true));
		$users->dropIndex('name_1');
		truthy(in_array('asyncio_users',$client->listCollections(),true));
		truthy(in_array($client->getDatabase(),$client->listDatabases(),true));
		same(2,$users->deleteMany());
		$users->drop();
		$users->drop();
		$client->close();
		throws(ConnectionError::class,fn() : ? array => $users->findOne(),'closed');
	});

	test('mongodb ( '.$target.' ) : iterates cursors in batches and runs bulk writes',function() use($target) : void {
		list($client,$items,$server) = mongo($target,'asyncio_items');
		$documents = array();
		for($i = 0;$i < 1000;$i++){
			$documents []= array('_id'=>$i,'value'=>$i * 2,'pad'=>str_repeat('x',200));
		}
		same(1000,count($items->insertMany($documents)));
		$cursor = $items->find(array(),array('batchSize'=>100,'sort'=>array('_id'=>1)));
		$sum = 0;
		$count = 0;
		foreach($cursor as $index => $document){
			same($count,$index);
			$sum += $document['value'];
			$count++;
		}
		same(array(1000,999000),array($count,$sum));
		truthy($cursor->isClosed());
		$partial = $items->find(array(),array('batchSize'=>10,'sort'=>array('_id'=>1)));
		same(0,$partial->fetch()['_id']);
		$partial->close();
		same(null,$partial->fetch());
		if(is_null($server) === false){
			same(1,$server->killed);
			same(array(),$server->cursors);
		}
		same(500,count($items->aggregate(array(array('$match'=>array('_id'=>array('$gte'=>500)))),array('batchSize'=>50))->all()));
		same(array(7),array_column($items->find(array('_id'=>7),array('limit'=>1))->all(),'_id'));
		$summary = $items->bulkWrite(array(
			array('insertOne'=>array(array('_id'=>5000,'value'=>1))),
			array('insertOne'=>array(array('value'=>2))),
			array('updateOne'=>array(array('_id'=>5000),array('$set'=>array('value'=>10)))),
			array('updateMany'=>array(array('_id'=>array('$lt'=>3)),array('$set'=>array('flag'=>true)))),
			array('updateOne'=>array(array('_id'=>6000),array('$set'=>array('value'=>3)),array('upsert'=>true))),
			array('replaceOne'=>array(array('_id'=>1),array('value'=>'replaced'))),
			array('deleteOne'=>array(array('_id'=>2))),
			array('deleteMany'=>array(array('_id'=>array('$gte'=>990,'$lt'=>1000))))
		));
		same(array(2,5,5,11,1),array($summary['insertedCount'],$summary['matchedCount'],$summary['modifiedCount'],$summary['deletedCount'],$summary['upsertedCount']));
		same(array(4=>6000),$summary['upsertedIds']);
		same(5000,$summary['insertedIds'][0]);
		truthy($summary['insertedIds'][1] instanceof ObjectId);
		same(array('_id'=>1,'value'=>'replaced'),$items->findOne(array('_id'=>1)));
		$unordered = $items->bulkWrite(array(array('insertOne'=>array(array('_id'=>7000))),array('deleteOne'=>array(array('_id'=>3))),array('insertOne'=>array(array('_id'=>7001)))),false);
		same(array(2,1),array($unordered['insertedCount'],$unordered['deletedCount']));
		throws(\InvalidArgumentException::class,fn() : array => $items->bulkWrite(array(array('explode'=>array()))));
		$items->drop();
		$client->close();
	});

	test('mongodb ( '.$target.' ) : multiplexes concurrent commands and bounds memory',function() use($target) : void {
		list($client,$items) = mongo($target,'asyncio_load');
		$futures = array();
		for($i = 0;$i < 200;$i++){
			$futures []= async(fn() : mixed => $items->insertOne(array('_id'=>$i,'n'=>$i)));
		}
		same(range(0,199),await($futures));
		$futures = array();
		for($i = 0;$i < 200;$i++){
			$futures []= async(fn() : mixed => $items->findOne(array('_id'=>$i))['n']);
		}
		same(range(0,199),await($futures));
		$items->deleteMany();
		$pad = str_repeat('y',1000);
		for($chunk = 0;$chunk < 20;$chunk++){
			$documents = array();
			for($i = 0;$i < 1000;$i++){
				$documents []= array('_id'=>$chunk * 1000 + $i,'pad'=>$pad);
			}
			$items->insertMany($documents);
		}
		$count = 0;
		$used = memory(function() use($items,&$count) : void {
			foreach($items->find(array(),array('batchSize'=>500)) as $document){
				$count++;
			}
		});
		same(20000,$count);
		truthy($used < 6 << 20,'Iterating used '.$used.' bytes');
		$large = str_repeat(random_bytes(1 << 10),8000);
		$items->insertOne(array('_id'=>'large','body'=>new Binary($large)));
		truthy($items->findOne(array('_id'=>'large'))['body']->data === $large,'The large document changed on the way');
		$items->drop();
		$client->close();
	});
}

test('mongodb : answers out of order replies and cancels without losing the connection',function() : void {
	$server = new Mongod;
	$client = new MongoDB($server->dsn());
	$order = array();
	$slow = async(function() use($client,&$order) : void {
		$client->command(array('asyncioSleep'=>300));
		$order []= 'slow';
	});
	$fast = async(function() use($client,&$order) : void {
		$client->command(array('asyncioSleep'=>20));
		$order []= 'fast';
	});
	$ticks = 0;
	$ticker = async(function() use(&$ticks) : void {
		for($i = 0;$i < 20;$i++){
			delay(0.01);
			$ticks++;
		}
	});
	await(array($slow,$fast,$ticker));
	same(array('fast','slow'),$order);
	truthy($ticks === 20);
	$started = microtime(true);
	throws(CancelledError::class,fn() : array => $client->command(array('asyncioSleep'=>2000),null,new TimeoutCancellation(0.1)));
	truthy(microtime(true) - $started < 0.5);
	truthy($client->ping());
	same(1,$server->connections);
	$client->close();
});

test('mongodb : survives tiny chunks , split batches and dropped connections',function() : void {
	$server = new Mongod(array('user'=>'pass'),chunk : 3,batch : 3);
	$client = new MongoDB($server->dsn('user'));
	$items = $client->collection('chunks');
	same(10,count($items->insertMany(array_map(static fn(int $i) : array => array('_id'=>$i,'text'=>str_repeat('z',300)),range(1,10)))));
	same(array(3,3,3,1),array_map(static fn(array $command) : int => count($command['documents']),array_values(array_filter($server->commands,static fn(array $command) : bool => array_key_first($command) === 'insert'))));
	same(range(1,10),array_column($items->find(array(),array('batchSize'=>4,'sort'=>array('_id'=>1)))->all(),'_id'));
	$waiting = async(fn() : \Throwable => throws(ConnectionError::class,fn() : array => $client->command(array('asyncioSleep'=>3000))));
	delay(0.05);
	throws(ConnectionError::class,fn() : array => $client->command(array('asyncioDrop'=>1)));
	$waiting->await();
	truthy($client->isAlive() === false);
	same(10,$items->countDocuments());
	same(2,$server->connections);
	$client->close();
	throws(ConnectionError::class,fn() : bool => (new MongoDB('mongodb://127.0.0.1:1/x?connect_timeout=2'))->command(array('ping'=>1)) === array());
	$garbage = serve(static function(StreamSocket $socket) : void {
		$socket->read();
		$socket->write(pack('V4',36,1,1,2004).str_repeat(chr(0),20));
		delay(0.1);
	});
	throws(ProtocolError::class,fn() : array => (new MongoDB('mongodb://127.0.0.1:'.$garbage.'/x'))->command(array('ping'=>1)),'opcode');
});

?>