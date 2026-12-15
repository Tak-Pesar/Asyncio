<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

final class PostgreSQL extends Sql {
	private const int PROTOCOL = 196608;
	private const int SSL_REQUEST = 80877103;
	private const int CANCEL_REQUEST = 80877102;

	private const int TEXT = 0;
	private const int INTEGER = 1;
	private const int FLOAT = 2;
	private const int BOOLEAN = 3;
	private const int BYTES = 4;

	private const array KINDS = array(
		16=>self::BOOLEAN,
		17=>self::BYTES,
		20=>self::INTEGER,
		21=>self::INTEGER,
		23=>self::INTEGER,
		26=>self::INTEGER,
		700=>self::FLOAT,
		701=>self::FLOAT
	);
	private const array ARRAYS = array(
		1000=>16,
		1001=>17,
		1005=>21,
		1007=>23,
		1016=>20,
		1028=>26,
		1021=>700,
		1022=>701,
		1009=>25,
		1014=>1042,
		1015=>1043,
		1231=>1700,
		199=>114,
		3807=>3802,
		2951=>2950,
		1115=>1114,
		1185=>1184,
		1182=>1082,
		1183=>1083
	);
	private const array FIELDS = array(
		'S'=>'severity',
		'C'=>'code',
		'M'=>'message',
		'D'=>'detail',
		'H'=>'hint',
		'P'=>'position',
		'W'=>'where',
		's'=>'schema',
		't'=>'table',
		'c'=>'column',
		'd'=>'datatype',
		'n'=>'constraint'
	);

	protected string $placeholder = 'dollar';
	protected bool $backslashes = false;
	private int $processId = 0;
	private int $secretKey = 0;
	private string $state = 'I';
	private int $counter = 0;
	private array $parameters = array();
	private array $statements = array();
	private ? \Closure $notice = null;
	private ? \Closure $notification = null;

	public function getProcessId() : int {
		return $this->processId;
	}
	public function getParameter(string $name) : ? string {
		return $this->parameters[$name] ?? null;
	}
	public function getServerVersion() : string {
		return strval($this->getParameter('server_version'));
	}
	public function onNotice(? callable $callback) : void {
		$this->notice = is_null($callback) ? null : $callback(...);
	}
	public function onNotification(? callable $callback) : void {
		$this->notification = is_null($callback) ? null : $callback(...);
	}
	public function inTransaction() : bool {
		return $this->state !== 'I';
	}
	protected function handshake() : void {
		$this->statements = array();
		$this->parameters = array();
		$this->state = 'I';
		$config = $this->config;
		if(is_null($config->tls) === false){
			$this->stream->write(pack('NN',8,self::SSL_REQUEST));
			if($this->stream->read(1) !== 'S'){
				throw new ConnectionError('The server does not support TLS');
			}
			$this->stream->encrypt();
		}
		$username = is_null($config->username) ? 'postgres' : $config->username;
		$password = strval($config->password);
		$startup = array(
			'user'=>$username,
			'database'=>is_null($config->database) ? $username : $config->database,
			'client_encoding'=>'UTF8',
			'application_name'=>strval($config->option('application_name','asyncio'))
		);
		foreach(array('options','search_path','timezone') as $name){
			if(is_string($config->option($name))){
				$startup[$name === 'timezone' ? 'TimeZone' : $name] = $config->option($name);
			}
		}
		$payload = pack('N',self::PROTOCOL);
		foreach($startup as $name => $value){
			$payload .= $name.chr(0).$value.chr(0);
		}
		$payload .= chr(0);
		$this->stream->write(pack('N',strlen($payload) + 4).$payload);
		$scram = null;
		while(true){
			list($type,$payload) = $this->receive();
			if($type === 'R'){
				$code = unpack('N',$payload)[1];
				switch($code){
					case 0:
						break;
					case 3:
						$this->stream->write(self::message('p',$password.chr(0)));
						break;
					case 5:
						$this->stream->write(self::message('p','md5'.md5(md5($password.$username).substr($payload,4,4)).chr(0)));
						break;
					case 10:
						$mechanisms = explode(chr(0),rtrim(substr($payload,4),chr(0)));
						if(in_array('SCRAM-SHA-256',$mechanisms,true) === false){
							throw new UnsupportedError('None of the SASL mechanisms '.implode(' , ',$mechanisms).' is supported');
						}
						$scram = new Scram('sha256',strval(null),Scram::prepare($password));
						$first = $scram->first();
						$this->stream->write(self::message('p','SCRAM-SHA-256'.chr(0).pack('N',strlen($first)).$first));
						break;
					case 11:
						is_null($scram) and throw new ProtocolError('Unexpected SASL challenge');
						$this->stream->write(self::message('p',$scram->final(substr($payload,4))));
						break;
					case 12:
						is_null($scram) and throw new ProtocolError('Unexpected SASL outcome');
						$scram->verify(substr($payload,4));
						break;
					default:
						throw new UnsupportedError('The authentication method '.$code.' is not supported');
				}
			} else if($type === 'K'){
				list(,$this->processId,$this->secretKey) = unpack('N2',$payload);
			} else if($type === 'Z'){
				$this->state = $payload[0];
				break;
			} else if($type === 'E'){
				$error = $this->error($payload);
				if(str_starts_with(strval($error->state),'28')){
					throw new AuthenticationError($error->getMessage(),0,$error);
				} else {
					throw new ConnectionError($error->getMessage(),0,$error);
				}
			} else {
				throw new ProtocolError('Unexpected message '.$type.' during the startup');
			}
		}
	}
	protected function rows(string $sql,array $parameters,bool $prepared) : \Generator {
		$yielded = false;
		for($attempt = 0;true;$attempt++){
			$names = array();
			$kinds = array();
			$cached = false;
			if($prepared){
				$cached = array_key_exists($sql,$this->statements);
				$statement = $this->statement($sql);
				if(count($parameters) !== count($statement['types'])){
					throw new \InvalidArgumentException('The query expects '.count($statement['types']).' parameters , '.count($parameters).' given');
				}
				$names = $statement['names'];
				$kinds = $statement['kinds'];
				$formats = strval(null);
				$values = strval(null);
				foreach(array_values($parameters) as $index => $value){
					$oid = $statement['types'][$index];
					$binary = $oid === 17 && is_string($value);
					$value = $binary ? $value : $this->encode($value,$oid);
					$formats .= pack('n',intval($binary));
					$values .= is_null($value) ? pack('N',0xffffffff) : pack('N',strlen($value)).$value;
				}
				$count = pack('n',count($parameters));
				$bind = chr(0).$statement['name'].chr(0).$count.$formats.$count.$values.pack('n2',1,0);
				$this->stream->write(self::message('B',$bind).self::message('E',chr(0).pack('N',0)).self::message('S',strval(null)));
			} else {
				$this->stream->write(self::message('Q',$sql.chr(0)));
			}
			$error = null;
			while(true){
				list($type,$payload) = $this->receive();
				if($type === 'D'){
					$row = array();
					$offset = 2;
					foreach($kinds as $index => $kind){
						$length = unpack('N',$payload,$offset)[1];
						$offset += 4;
						if($length === 0xffffffff){
							$row[$names[$index]] = null;
						} else {
							$value = substr($payload,$offset,$length);
							$offset += $length;
							$row[$names[$index]] = $kind === self::TEXT ? $value : $this->decode($kind,$value);
						}
					}
					$yielded = true;
					yield 'row' => $row;
				} else if($type === 'T'){
					list($names,$kinds) = $this->description($payload);
					$yielded = true;
					yield 'columns' => $names;
				} else if($type === '2'){
					if(empty($names) === false){
						$yielded = true;
						yield 'columns' => $names;
					}
				} else if($type === 'C'){
					$tag = rtrim($payload,chr(0));
					$parts = explode(chr(32),$tag);
					$yielded = true;
					yield 'result' => array(ctype_digit(end($parts)) ? intval(end($parts)) : 0,null,$tag);
					if($prepared === false){
						$names = array();
						$kinds = array();
					}
				} else if($type === 'I'){
					yield 'result' => array(0,null,null);
				} else if($type === 'E'){
					$error ??= $this->error($payload,$sql);
				} else if($type === 'Z'){
					$this->state = $payload[0];
					break;
				} else if($type === 'G' or $type === 'W'){
					$error ??= new UnsupportedError('COPY FROM STDIN is not supported');
					$this->stream->write(self::message('f','COPY is not supported'.chr(0)).($prepared ? self::message('S',strval(null)) : strval(null)));
				} else if($type === 'H'){
					$error ??= new UnsupportedError('COPY TO STDOUT is not supported');
				}
			}
			if(is_null($error)){
				break;
			}
			if($cached and $yielded === false and $attempt === 0 and $error instanceof QueryError and in_array($error->state,array('0A000','26000'),true)){
				unset($this->statements[$sql]);
				continue;
			}
			throw $error;
		}
	}
	protected function describe(string $sql) : void {
		$this->statement($sql);
	}
	protected function forget(string $sql) : void {
		if(array_key_exists($sql,$this->statements)){
			$name = $this->statements[$sql]['name'];
			unset($this->statements[$sql]);
			if($name !== strval(null)){
				$this->stream->write(self::message('C','S'.$name.chr(0)).self::message('S',strval(null)));
				$this->settle();
			}
		}
	}
	protected function probe() : void {
		$this->stream->write(self::message('Q',chr(0)));
		$error = $this->settle();
		is_null($error) || throw $error;
	}
	protected function quit() : void {
		$this->stream->write(self::message('X',strval(null)));
	}
	protected function interrupt() : void {
		$stream = new Stream($this->config);
		try {
			$stream->connect();
			if(is_null($this->config->tls) === false){
				$stream->write(pack('NN',8,self::SSL_REQUEST));
				if($stream->read(1) === 'S'){
					$stream->encrypt();
				}
			}
			$stream->write(pack('N4',16,self::CANCEL_REQUEST,$this->processId,$this->secretKey));
		} finally {
			$stream->close();
		}
	}
	private function statement(string $sql) : array {
		if(array_key_exists($sql,$this->statements)){
			return $this->statements[$sql];
		}
		$limit = max(0,intval($this->config->option('statement_cache',256)));
		$name = $limit > 0 ? 'asyncio_'.(++$this->counter) : strval(null);
		$this->stream->write(self::message('P',$name.chr(0).$sql.chr(0).pack('n',0)).self::message('D','S'.$name.chr(0)).self::message('S',strval(null)));
		$statement = array('name'=>$name,'types'=>array(),'names'=>array(),'kinds'=>array());
		$error = null;
		while(true){
			list($type,$payload) = $this->receive();
			if($type === 't'){
				$statement['types'] = array_values(unpack('N*',$payload,2));
			} else if($type === 'T'){
				list($statement['names'],$statement['kinds']) = $this->description($payload);
			} else if($type === 'E'){
				$error ??= $this->error($payload,$sql);
			} else if($type === 'Z'){
				$this->state = $payload[0];
				break;
			}
		}
		is_null($error) || throw $error;
		if($limit > 0){
			while(count($this->statements) >= $limit){
				$this->forget(strval(array_key_first($this->statements)));
			}
			$this->statements[$sql] = $statement;
		}
		return $statement;
	}
	private function settle() : ? \Throwable {
		$error = null;
		while(true){
			list($type,$payload) = $this->receive();
			if($type === 'E'){
				$error ??= $this->error($payload);
			} else if($type === 'Z'){
				$this->state = $payload[0];
				return $error;
			}
		}
	}
	private function description(string $payload) : array {
		$names = array();
		$kinds = array();
		$count = unpack('n',$payload)[1];
		$offset = 2;
		for($i = 0;$i < $count;$i++){
			$end = intval(strpos($payload,chr(0),$offset));
			$names []= substr($payload,$offset,$end - $offset);
			$oid = unpack('N',$payload,$end + 7)[1];
			$kinds []= array_key_exists($oid,self::ARRAYS) ? - self::ARRAYS[$oid] : (self::KINDS[$oid] ?? self::TEXT);
			$offset = $end + 19;
		}
		return array($names,$kinds);
	}
	private function decode(int $kind,string $value) : mixed {
		switch($kind){
			case self::INTEGER:
				return intval($value);
			case self::FLOAT:
				return match($value){
					'NaN' => NAN,
					'Infinity' => INF,
					'-Infinity' => - INF,
					default => floatval($value)
				};
			case self::BOOLEAN:
				return $value === 't';
			case self::BYTES:
				if(str_starts_with($value,'\\x')){
					return strval(hex2bin(substr($value,2)));
				} else {
					return preg_replace_callback('/\\\\(\\\\|[0-7]{3})/',static fn(array $match) : string => $match[1] === chr(92) ? chr(92) : chr(intval(octdec($match[1]))),$value);
				}
			default:
				$offset = intval(strpos($value,chr(123)));
				$element = - $kind;
				return $this->collection($value,$offset,self::KINDS[$element] ?? self::TEXT);
		}
	}
	private function collection(string $text,int &$offset,int $kind) : array {
		$items = array();
		$length = strlen($text);
		$offset++;
		while($offset < $length){
			$char = $text[$offset];
			if($char === chr(125)){
				$offset++;
				break;
			} else if($char === chr(44)){
				$offset++;
			} else if($char === chr(123)){
				$items []= $this->collection($text,$offset,$kind);
			} else if($char === chr(34)){
				$value = strval(null);
				for($offset++;$offset < $length and $text[$offset] !== chr(34);$offset++){
					if($text[$offset] === chr(92)){
						$offset++;
					}
					$value .= $text[$offset];
				}
				$offset++;
				$items []= $kind === self::TEXT ? $value : $this->decode($kind,$value);
			} else {
				$end = $offset + strcspn($text,',}',$offset);
				$value = substr($text,$offset,$end - $offset);
				$offset = $end;
				if($value === 'NULL'){
					$items []= null;
				} else {
					$items []= $kind === self::TEXT ? $value : $this->decode($kind,$value);
				}
			}
		}
		return $items;
	}
	private function encode(mixed $value,int $oid) : ? string {
		if(is_null($value) or is_string($value)){
			return $value;
		} else if(is_bool($value)){
			return $oid === 16 ? ($value ? 't' : 'f') : strval(intval($value));
		} else if(is_int($value)){
			return strval($value);
		} else if(is_float($value)){
			return is_nan($value) ? 'NaN' : (is_infinite($value) ? ($value > 0 ? 'Infinity' : '-Infinity') : var_export($value,true));
		} else if($value instanceof \DateTimeInterface){
			return $value->format('Y-m-d H:i:s.uP');
		} else if($value instanceof \BackedEnum){
			return strval($value->value);
		} else if($value instanceof \Stringable){
			return strval($value);
		} else if(is_array($value) and array_is_list($value) and in_array($oid,array(114,3802),true) === false){
			return $this->literal($value,self::ARRAYS[$oid] ?? 0);
		} else {
			return json_encode($value,JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
		}
	}
	private function literal(array $values,int $oid) : string {
		$items = array();
		foreach($values as $value){
			if(is_null($value)){
				$items []= 'NULL';
			} else if(is_array($value) and array_is_list($value) and in_array($oid,array(114,3802),true) === false){
				$items []= $this->literal($value,$oid);
			} else {
				$text = ($oid === 17 and is_string($value)) ? '\\x'.bin2hex($value) : strval($this->encode($value,$oid));
				$items []= chr(34).addcslashes($text,chr(34).chr(92)).chr(34);
			}
		}
		return chr(123).implode(chr(44),$items).chr(125);
	}
	private function error(string $payload,? string $sql = null) : QueryError {
		$fields = self::fields($payload);
		return new QueryError($fields['message'] ?? 'Unknown error',0,$fields['code'] ?? null,$sql,$fields);
	}
	private static function fields(string $payload) : array {
		$fields = array();
		foreach(explode(chr(0),$payload) as $field){
			if($field !== strval(null)){
				$fields[self::FIELDS[$field[0]] ?? $field[0]] = substr($field,1);
			}
		}
		return $fields;
	}
	private function receive() : array {
		while(true){
			$header = $this->stream->read(5);
			$length = unpack('N',$header,1)[1] - 4;
			if($length < 0){
				throw $this->stream->fail(new ProtocolError('Malformed message from the server'));
			}
			$payload = $length > 0 ? $this->stream->read($length) : strval(null);
			switch($header[0]){
				case 'N':
					if(is_null($this->notice) === false){
						call_user_func($this->notice,self::fields($payload));
					}
					break;
				case 'A':
					if(is_null($this->notification) === false){
						$parts = explode(chr(0),substr($payload,4));
						call_user_func($this->notification,$parts[0],$parts[1] ?? strval(null),unpack('N',$payload)[1]);
					}
					break;
				case 'S':
					$parts = explode(chr(0),$payload);
					$this->parameters[$parts[0]] = $parts[1] ?? strval(null);
					break;
				default:
					return array($header[0],$payload);
			}
		}
	}
	private static function message(string $type,string $payload) : string {
		return $type.pack('N',strlen($payload) + 4).$payload;
	}
}

?>