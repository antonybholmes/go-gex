package db

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/antonybholmes/go-gex"
	"github.com/antonybholmes/go-sys"
	"github.com/antonybholmes/go-sys/collections"
	"github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-web/auth/sqlite"
	webquery "github.com/antonybholmes/go-web/query"
)

type (
	DB struct {
		conn *sql.DB
		dir  string
	}
)

const (
	GenesSql = `SELECT 
		g.public_id, 
		g.gene_id, 
		g.symbol 
		FROM genes g
		ORDER BY g.symbol`

	GenomesSql = `SELECT
		g.id,
		g.public_id,
		g.name
		FROM genomes g
		ORDER BY g.name`

	TechnologiesSQL = `SELECT
		t.id,
		t.public_id,
		t.name
		FROM technologies t
		ORDER BY t.name`

	// AllTechnologiesSQL = `SELECT DISTINCT
	// 	species,
	// 	technology,
	// 	platform
	// 	FROM datasets
	// 	ORDER BY species, technology, platform`

	GenomeTechnologySQL = `SELECT 
		g.id AS genome_id,
		g.public_id AS genome_public_id,
		g.name AS genome_name,
		t.id AS technology_id,
		t.public_id AS technology_public_id,
		t.name AS technology_name
		FROM datasets d
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		JOIN genomes g ON d.genome_id = g.id
		JOIN technologies t ON d.technology_id = t.id
		WHERE
			d.public_id = :id`

	BaseDatasetsSQL = `SELECT 
		d.id,
		d.public_id,
		d.name,
		d.platform,
		d.institution,
		g.id AS genome_id,
		g.public_id AS genome_public_id,
		g.name AS genome_name,
		t.id AS technology_id,
		t.public_id AS technology_public_id,
		t.name AS technology_name,
		s.id AS sample_id,
		s.public_id AS sample_public_id,
		s.name AS sample_name,
		m.name AS metadata_name,
		smd.value AS metadata_value,
		m.color AS metadata_color
		FROM datasets d
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		JOIN genomes g ON d.genome_id = g.id
		JOIN technologies t ON d.technology_id = t.id
		JOIN samples s ON s.dataset_id = d.id
		JOIN sample_metadata smd ON smd.sample_id = s.id
		JOIN metadata m ON smd.metadata_id = m.id
		WHERE
			<<PERMISSIONS>>`

	// DatasetsSQL = BaseDatasetsSQL +
	// 	` AND d.genome_id = :gid
	// 	AND d.technology_id = :tid
	// 	ORDER BY d.name, s.name, m.name`

	// samples are ordered by id to ensure consistent order of metadata for each sample as it was read from its original source file
	DatasetsSQL = BaseDatasetsSQL +
		` AND LOWER(g.name) = :genome 
		AND LOWER(t.name) = :technology
		ORDER BY d.name, s.id, m.name`

	DatasetFromIdSQL = BaseDatasetsSQL + ` AND d.public_id = :id`

	BasicDatasetSQL = `SELECT
		d.id,
		d.public_id,
		d.name
		FROM datasets d
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		WHERE
			<<PERMISSIONS>>
			AND d.public_id = :id`

	SamplesSQL = `SELECT
		samples.id,
		samples.name
		FROM samples
		ORDER BY samples.id`

	MetadataSQL = `SELECT
		m.id,
		m.public_id,
		m.name,
		m.color
		FROM metadata m
		ORDER BY m.name`

	// order by sample id and then sample_metadata.id to ensure consistent order of metadata for each sample
	// as it was read from its original source file
	SampleMetadataSQL = `SELECT
		s.id AS sample_id,
		m.id AS metadata_id,
		m.public_id,
		m.name,
		smd.value,
		m.color
		FROM sample_metadata smd
		JOIN metadata m ON smd.metadata_id = m.id
		JOIN samples s ON smd.sample_id = s.id
		ORDER by s.id, smd.id`

	// ExprTypesSQL = `SELECT DISTINCT
	// 	e.id,
	// 	e.public_id,
	// 	e.name
	// 	FROM expr_types e
	// 	JOIN Probes ex ON e.Probes_type_id = ex.Probes_type_id
	// 	JOIN datasets d ON ex.dataset_id = d.id
	// 	JOIN dataset_permissions dp ON d.id = dp.dataset_id
	// 	JOIN permissions p ON dp.permission_id = p.id
	// 	WHERE
	// 		<<PERMISSIONS>>
	// 		AND <<DATASETS>>
	// 	ORDER BY e.name`

	ExprTypesSQL = `SELECT DISTINCT
		e.id,
		e.public_id,
		e.name
		FROM expression_types e
		JOIN expression ex ON e.id = ex.expression_type_id
		JOIN datasets d ON ex.dataset_id = d.id
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		WHERE
			d.id = :id
		ORDER BY e.name`

	ExprTypeSQL = `SELECT
		e.id,
		e.public_id,
		e.name
		FROM expression_types e
		WHERE
			e.public_id = :id
			OR LOWER(e.name) = LOWER(:name)
		LIMIT 1`

	// GeneSQL = `SELECT
	// 	g.public_id,
	// 	g.ensembl,
	// 	g.refseq,
	// 	g.ncbi,
	// 	g.symbol
	// 	FROM genes g
	// 	WHERE
	// 		g.public_id = :id OR
	// 		LOWER(g.ensembl) = :id OR
	// 		LOWER(g.refseq) = :id OR
	// 		LOWER(g.symbol) LIKE :id
	// 	LIMIT 1`

	CreateIdTableSQL = `CREATE TEMP TABLE IF NOT EXISTS ids (
        id TEXT NOT NULL UNIQUE,
        ord INTEGER NOT NULL
    )`

	// Ids we want to seach for e.g. either probe ids or gene symbols or gene ids
	// are inserted into a temp table with an order column to maintain the order of the input genes
	InsertIdSQL = `INSERT INTO ids (id, ord) VALUES (LOWER(:id), :ord) ON CONFLICT(id) DO NOTHING`

	ProbesSQL = `SELECT DISTINCT
		p.probe_id,
		p.probe_public_id,
		p.probe_name,
		p.probe_symbol,
		p.gid, 
		p.gene_public_id,
		p.source,
		p.gene_id,
		p.symbol,
		p.ensembl,
		p.refseq,
		p.ncbi
		FROM (
			SELECT DISTINCT
			p.id AS probe_id,
			p.public_id AS probe_public_id,
			p.name AS probe_name,
			p.symbol AS probe_symbol,
			COALESCE(ge.id, -1) AS gid, 
			COALESCE(ge.public_id, '') AS gene_public_id,
			CASE COALESCE(ge.source_id, -1) 
				WHEN 1 THEN 'HGNC'
				WHEN 2 THEN 'MGI'
				ELSE ''
			END AS source,
			COALESCE(ge.gene_id, '') AS gene_id,
			COALESCE(ge.symbol, '') AS symbol,
			COALESCE(ge.ensembl, '') AS ensembl,
			COALESCE(ge.refseq, '') AS refseq,
			COALESCE(ge.ncbi, '') AS ncbi,
			ids.ord
			FROM probes p
			JOIN genomes g ON g.id = p.genome_id
			JOIN technologies t ON t.id = p.technology_id
			LEFT JOIN genes ge ON ge.id = p.gene_id
			LEFT JOIN alt_gene_names agn ON agn.gene_id = ge.id
			JOIN ids ON (
				p.public_id = ids.id
				OR LOWER(p.name) LIKE ids.id
				OR LOWER(p.symbol) LIKE ids.id
				OR ge.public_id = ids.id
				OR LOWER(ge.gene_id) = ids.id
				OR LOWER(ge.symbol) LIKE ids.id
				OR LOWER(ge.ensembl) = ids.id
				OR LOWER(ge.refseq) = ids.id
				OR LOWER(agn.name) = ids.id
			)
			WHERE
				g.id = :genome
				AND t.id = :technology
		) p
		ORDER BY p.ord`

	// ProbeIdsSQL = `SELECT DISTINCT
	// 	p.id AS probe_id,
	// 	p.public_id AS probe_public_id,
	// 	p.name AS probe_name
	// 	FROM probes p
	// 	JOIN genes g ON g.id = p.gene_id
	// 	JOIN ids i ON (
	// 		p.public_id = i.id
	// 		OR p.name LIKE i.id
	// 		OR g.public_id = i.id
	// 		OR g.symbol LIKE i.id
	// 		OR g.ensembl = i.id
	// 		OR g.refseq = i.id
	// 	)
	// 	ORDER BY i.ord`

	// ExprSQL = `SELECT
	// 	p.id,
	// 	p.public_id,
	// 	p.name,
	// 	f.url,
	// 	e.offset
	// 	FROM Probes e
	// 	JOIN datasets d ON ex.dataset_id = e.id
	// 	JOIN dataset_permissions dp ON d.id = dp.dataset_id
	// 	JOIN probes p ON e.probe_id = p.id
	// 	JOIN files f ON e.file_id = f.id
	// 	WHERE
	// 		<<PERMISSIONS>>
	// 		AND <<PROBES>>
	// 		AND e.Probes_type_id = :expr_type
	// 		AND d.public_id = :dataset
	// 	ORDER BY p.name`

	ExprSQL = `SELECT
		f.url,
		e.offset,
		e.length
		FROM expression e
		JOIN datasets d ON d.id = e.dataset_id
		JOIN dataset_permissions dp ON d.id = dp.dataset_id
		JOIN permissions p ON dp.permission_id = p.id
		JOIN files f ON e.file_id = f.id
		WHERE 
			<<PERMISSIONS>>
			AND e.probe_id = :probe
			AND e.expression_type_id = :type
			AND d.public_id = :dataset`
)

var (
	instance *DB
	once     sync.Once
)

func Init(path string) {
	once.Do(func() {
		instance = &DB{conn: sys.Must(sql.Open(db.Sqlite3DB, path+db.SqliteDSN)), dir: path}
	})

}

func Close() error {
	return instance.conn.Close()
}

func Genomes() ([]*db.Entity, error) {

	genomes := make([]*db.Entity, 0, 10)

	rows, err := instance.conn.Query(GenomesSql)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	for rows.Next() {
		var genome db.Entity

		err := rows.Scan(
			&genome.ID,
			&genome.PublicID,
			&genome.Name)

		if err != nil {
			return nil, err
		}

		genomes = append(genomes, &genome)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return genomes, nil
}

func Technologies() ([]*db.Entity, error) {

	technologies := make([]*db.Entity, 0, 10)

	rows, err := instance.conn.Query(TechnologiesSQL)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	for rows.Next() {
		var technology db.Entity

		err := rows.Scan(
			&technology.ID,
			&technology.PublicID,
			&technology.Name)

		if err != nil {
			return nil, err
		}

		technologies = append(technologies, &technology)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return technologies, nil
}

// func  Technologies(genome string) ([]string, error) {

// 	platforms := make([]string, 0, 10)

// 	rows, err := instance.conn.Query(TechnologiesSQL, sql.Named("id", genome))

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer rows.Close()

// 	for rows.Next() {
// 		var platform string

// 		err := rows.Scan(
// 			&platform)

// 		if err != nil {
// 			return nil, err
// 		}

// 		platforms = append(platforms, platform)
// 	}

// 	return platforms, nil
// }

// func  AllTechnologies() (map[string]map[string][]string, error) {

// 	technologies := make(map[string]map[string][]string)

// 	rows, err := instance.conn.Query(AllTechnologiesSQL)

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer rows.Close()

// 	var species string
// 	var technology string
// 	var platform string

// 	for rows.Next() {

// 		err := rows.Scan(&species,
// 			&technology,
// 			&platform)

// 		if err != nil {
// 			return nil, err
// 		}

// 		if technologies[species] == nil {
// 			technologies[species] = make(map[string][]string)
// 		}

// 		if technologies[species][technology] == nil {
// 			technologies[species][technology] = make([]string, 0, 10)
// 		}

// 		technologies[species][technology] = append(technologies[species][technology], platform)

// 	}

// 	return technologies, nil
// }

func Datasets(genome string,
	technology string,
	permissions []string,
	isAdmin bool) ([]*gex.Dataset, error) {

	genome, err := webquery.ValidateLowerCaseValue(genome)
	if err != nil {
		return nil, err
	}

	technology, err = webquery.ValidateLowerCaseValue(technology)
	if err != nil {
		return nil, err
	}

	namedArgs := []any{sql.Named("genome", genome),
		sql.Named("technology", technology)}

	//log.Debug().Msgf("Query: %s, Args: %v", DatasetsSQL, namedArgs)

	query, err := sqlite.MakePermissionsSql(DatasetsSQL, isAdmin, permissions, &namedArgs)
	if err != nil {
		return nil, err
	}

	rows, err := instance.conn.Query(query, namedArgs...)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	datasets := make([]*gex.Dataset, 0, 10)

	var currentDataset *gex.Dataset
	var currentSample *gex.Sample

	for rows.Next() {
		var dataset gex.Dataset
		var genome db.Entity
		var technology db.Entity
		var sample gex.Sample
		var metadata gex.NamedValue

		//dataset.Genome = &db.Entity{}
		//dataset.Technology = &db.Entity{}
		//dataset.Samples = make([]*gex.Sample, 0, 10)

		err := rows.Scan(
			&dataset.ID,
			&dataset.PublicID,
			&dataset.Name,
			&dataset.Platform,
			&dataset.Institution,
			&genome.ID,
			&genome.PublicID,
			&genome.Name,
			&technology.ID,
			&technology.PublicID,
			&technology.Name,
			&sample.ID,
			&sample.PublicID,
			&sample.Name,
			&metadata.Name,
			&metadata.Value,
			&metadata.Color)

		if err != nil {
			return nil, err
		}

		if currentDataset == nil || currentDataset.ID != dataset.ID {
			currentDataset = &dataset
			currentDataset.Genome = &genome
			currentDataset.Technology = &technology
			currentDataset.Technology = &technology
			currentDataset.Samples = make([]*gex.Sample, 0, 20)
			datasets = append(datasets, &dataset)
		}

		if currentSample == nil || currentSample.ID != sample.ID {
			currentSample = &sample
			currentSample.Metadata = make([]*gex.NamedValue, 0, 20)
			currentDataset.Samples = append(currentDataset.Samples, currentSample)
		}

		currentSample.Metadata = append(currentSample.Metadata, &metadata)
	}

	// Add expr types

	for _, dataset := range datasets {
		dataset.ExprTypes = make([]*db.Entity, 0, 5)

		query, err = sqlite.MakePermissionsSql(ExprTypesSQL, isAdmin, permissions, &namedArgs)
		if err != nil {
			return nil, err
		}

		rows, err = instance.conn.Query(ExprTypesSQL, sql.Named("id", dataset.ID))

		for rows.Next() {
			var exprType db.Entity

			err := rows.Scan(&exprType.ID, &exprType.PublicID, &exprType.Name)

			if err != nil {
				return nil, err
			}

			dataset.ExprTypes = append(dataset.ExprTypes, &exprType)
		}
	}

	return datasets, nil
}

// used for search results where only basic dataset info is needed
func BasicDataset(datasetId string, permissions []string, isAdmin bool) (*db.Entity, error) {

	namedArgs := []any{sql.Named("id", datasetId)}

	query, err := sqlite.MakePermissionsSql(BasicDatasetSQL, isAdmin, permissions, &namedArgs)
	if err != nil {
		return nil, err
	}

	var ret db.Entity

	err = instance.conn.QueryRow(query, namedArgs...).Scan(
		&ret.ID,
		&ret.PublicID,
		&ret.Name)

	if err != nil {
		return nil, err
	}

	return &ret, nil
}

func Metadata() ([]*gex.NamedValue, error) {

	rows, err := instance.conn.Query(MetadataSQL)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	metadata := make([]*gex.NamedValue, 0, 20)

	for rows.Next() {
		var m gex.NamedValue

		err := rows.Scan(
			&m.ID,
			&m.PublicID,
			&m.Name,
			&m.Value,
			&m.Color)

		if err != nil {
			return nil, err
		}

		metadata = append(metadata, &m)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return metadata, nil
}

func Samples() ([]*gex.Sample, error) {

	rows, err := instance.conn.Query(SamplesSQL)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	samples := make([]*gex.Sample, 0, gex.DefaultNumSamples)
	sampleMap := make(map[int]*gex.Sample)

	for rows.Next() {
		var sample gex.Sample

		err := rows.Scan(
			&sample.ID,
			&sample.Name)

		if err != nil {

			return nil, err
		}

		// initialize alt names and metadata slices
		// to avoid nil slices
		// we can estimate the size to avoid too many allocations
		//sample.AltNames = make([]NameValueType, 0, 10)
		sample.Metadata = make([]*gex.NamedValue, 0, 10)

		samples = append(samples, &sample)
		sampleMap[sample.ID] = &sample
	}

	// add sample metadata to samples

	rows, err = instance.conn.Query(SampleMetadataSQL)

	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var sampleId int

	for rows.Next() {
		var m gex.NamedValue

		err := rows.Scan(&sampleId, &m.ID, &m.PublicID, &m.Name, &m.Value, &m.Color)

		if err != nil {
			return nil, err
		}

		sampleMap[sampleId].Metadata = append(sampleMap[sampleId].Metadata, &m)
	}

	return samples, nil
}

func ExprType(id string) (*db.Entity, error) {

	// We will ignore the error if the id is not a valid UUID and fall back to matching by name.
	uuid, _ := webquery.ValidateUUID(id)

	var ret db.Entity

	err := instance.conn.QueryRow(ExprTypeSQL, sql.Named("id", uuid), sql.Named("name", id)).Scan(
		&ret.ID,
		&ret.PublicID,
		&ret.Name)

	if err != nil {
		return nil, err
	}

	return &ret, nil
}

// func  DatasetCacheFromId(datasetId string) (*DatasetDB, error) {

// 	var id string
// 	var path string

// 	err := instance.conn.QueryRow(DatasetFromIdSQL, sql.Named("id", datasetId)).Scan(
// 		&id,
// 		&path)

// 	if err != nil {
// 		return nil, err
// 	}

// 	datasetCache := NewDatasetDB(gdb.dir, path)

// 	return datasetCache, nil
// }

// func  ExprTypes(datasetIds []string, isAdmin bool, permissions []string) ([]*db.Entity, error) {

// 	namedArgs := []any{}

// 	query := sqlite.MakePermissionsSql(ExprTypesSQL, isAdmin, permissions, &namedArgs)

// 	query = MakeInDatasetsSql(query, datasetIds, &namedArgs)

// 	allExprTypes := make(map[string]*db.Entity)

// 	rows, err := instance.conn.Query(query, namedArgs...)

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer rows.Close()

// 	for rows.Next() {
// 		var exprType db.Entity

// 		err := rows.Scan(
// 			&exprType.PublicId,
// 			&exprType.Name)

// 		if err != nil {
// 			return nil, err
// 		}

// 		if _, exists := allExprTypes[exprType.PublicId]; !exists {
// 			allExprTypes[exprType.PublicId] = &exprType
// 		}
// 	}

// 	ret := make([]*db.Entity, 0, len(datasetIds))

// 	for _, exprType := range allExprTypes {
// 		ret = append(ret, exprType)
// 	}

// 	sort.Slice(ret, func(i, j int) bool {
// 		return ret[i].Name < ret[j].Name
// 	})

// 	return ret, nil
// }

// func  FindGenes(genes []string) ([]*GexGene, error) {

// 	ret := make([]*GexGene, 0, len(genes))

// 	for _, g := range genes {
// 		var gene GexGene
// 		err := instance.conn.QueryRow(GeneSQL, sql.Named("id", g)).Scan(
// 			&gene.PublicId,
// 			&gene.Ensembl,
// 			&gene.Refseq,
// 			&gene.Ncbi,
// 			&gene.Name)

// 		if err != nil {
// 			// log that we couldn't find a gene, but continue
// 			// anyway to find as many as possible
// 			log.Error().Msgf("gene not found: %s: %v", g, err)

// 			//return nil, err
// 			continue
// 		}

// 		ret = append(ret, &gene)
// 	}

// 	return ret, nil
// }

func GenomeTechnology(datasetId string) (*db.Entity, *db.Entity, error) {

	var genome db.Entity
	var technology db.Entity

	err := instance.conn.QueryRow(GenomeTechnologySQL, sql.Named("id", datasetId)).Scan(
		&genome.ID,
		&genome.PublicID,
		&genome.Name,
		&technology.ID,
		&technology.PublicID,
		&technology.Name)

	if err != nil {
		return nil, nil, err
	}

	return &genome, &technology, nil
}

func FindProbes(genome, technology *db.Entity, genes []string) ([]*gex.Probe, error) {

	// use a transaction to insert gene ids into a temp table

	tx, err := instance.conn.BeginTx(context.Background(), &sql.TxOptions{
		ReadOnly: false,
	})

	if err != nil {
		return nil, err
	}

	defer tx.Rollback()

	_, err = tx.Exec(CreateIdTableSQL)

	if err != nil {
		return nil, err
	}

	_, err = tx.Exec(`DELETE FROM ids`)
	if err != nil {
		return nil, err
	}

	stmt, err := tx.Prepare(InsertIdSQL)

	if err != nil {
		return nil, err
	}

	defer stmt.Close()

	for i, gene := range genes {
		gene, err = webquery.ValidateValue(gene)
		if err != nil {
			return nil, err
		}

		//log.Debug().Msgf("inserting gene id: %s with ord: %d", gene, i+1)
		if _, err := stmt.Exec(sql.Named("id", gene), sql.Named("ord", i+1)); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	//
	// Join the ids with the probes table to find
	// matching probes whilst maintaining the gene
	// order
	//

	ret := make([]*gex.Probe, 0, len(genes))

	rows, err := instance.conn.Query(ProbesSQL,
		sql.Named("genome", genome.ID), sql.Named("technology", technology.ID))

	if err != nil {
		return nil, err
	}

	// /log.Debug().Msgf("query: %s, args: genome %s, technology %s", ProbesSQL, genome.ID, technology.ID)

	defer rows.Close()

	for rows.Next() {
		var probe gex.Probe

		// init the gene
		gene := gex.GexGene{}

		err := rows.Scan(
			&probe.ID,
			&probe.PublicID,
			&probe.Name,
			&probe.GeneSymbol,
			&gene.ID,
			&gene.PublicID,
			&gene.Source,
			&gene.GeneId,
			&gene.GeneSymbol,
			&gene.Ensembl,
			&gene.Refseq,
			&gene.Ncbi,
		)

		if err != nil {
			return nil, err
		}

		if gene.ID != -1 {
			probe.Gene = &gene
		}

		ret = append(ret, &probe)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return ret, nil
}

// func  FindProbes(genes []string) ([]*Idtype, error) {

// 	ret := make([]*Idtype, 0, len(genes))

// 	patternsSql, args := MakeOrderdPatternsClause(genes)

// 	query := strings.Replace(ProbeIdsSQL, "<<PATTERNS>>", patternsSql, 1)

// 	rows, err := instance.conn.Query(query, args...)

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer rows.Close()

// 	for rows.Next() {
// 		var probe Idtype
// 		err := rows.Scan(&probe.Id, &probe.PublicId, &probe.Name)

// 		if err != nil {
// 			return nil, err
// 		}

// 		ret = append(ret, &probe)
// 	}

// 	return ret, nil
// }

// func  FindSeqValues(datasetId string,
// 	exprType *ExprType,
// 	geneIds []string) (*SearchResults, error) {

// 	dsdb, err := gdb.DatasetCacheFromId(datasetId)

// 	if err != nil {
// 		log.Error().Msgf("error finding dataset cache from id %s: %v", datasetId, err)
// 		return nil, err
// 	}

// 	defer dsdb.Close()

// 	res, err := dsdb.FindSeqValues(exprType, geneIds)

// 	if err != nil {
// 		return nil, err
// 	}

// 	return res, nil
// }

// func  FindMicroarrayValues(datasetId string,
// 	geneIds []string) (*SearchResults, error) {

// 	dsdb, err := gdb.DatasetCacheFromId(datasetId)

// 	if err != nil {
// 		return nil, err
// 	}

// 	defer dsdb.Close()

// 	res, err := dsdb.FindMicroarrayValues(geneIds)

// 	if err != nil {
// 		return nil, err
// 	}

// 	return res, nil
// }

// using binary blobs for Probes values
func Expression(datasetId string,
	exprType *db.Entity,
	probes []*gex.Probe,
	isAdmin bool,
	permissions []string) (*gex.SearchResults, error) {

	//exprType, err := gdb.ExprType(exprTypeId)

	//if err != nil {
	//	return nil, err
	//}

	//probeIds, err := gdb.FindProbes(genes)

	dataset, err := BasicDataset(datasetId, permissions, isAdmin)

	if err != nil {
		return nil, err
	}

	ret := gex.SearchResults{
		Dataset:  dataset,
		ExprType: exprType,
		Probes:   make([]*gex.ExpressionProbe, 0, len(probes))}

	var url string
	var offset int64
	var length int

	for _, probe := range probes {
		namedArgs := []any{
			sql.Named("dataset", datasetId),
			sql.Named("probe", probe.ID),
			sql.Named("type", exprType.ID)}

		query, err := sqlite.MakePermissionsSql(ExprSQL, isAdmin, permissions, &namedArgs)
		if err != nil {
			return nil, err
		}

		err = instance.conn.QueryRow(query, namedArgs...).Scan(
			&url,
			&offset,
			&length)

		if err != nil {
			return nil, err
		}

		path := filepath.Join(instance.dir, url)

		// the offset is the start of a row block which consists
		// of a 4 byte unsigned int of the probe id, which can be
		// matched to the database and then the data
		_, values, err := readGeneBlock(path, offset, length)

		if err != nil {
			return nil, err
		}

		//log.Debug().Msgf("v %v  ", values)

		feature := gex.ExpressionProbe{Probe: probe, Values: values}

		ret.Probes = append(ret.Probes, &feature)
	}

	return &ret, nil
}

// func  FindSeqValues(dataset string,
// 	exprTypeId string,
// 	genes []string,
// 	isAdmin bool,
// 	permissions []string) (*SearchResults, error) {

// 	probes, err := gdb.FindProbes(genes)

// 	if err != nil {
// 		return nil, err
// 	}

// 	return gdb.Probes(dataset, exprTypeId, probes, isAdmin, permissions)
// }

// read a binary file containing float32 values with a given offset and count
// and return the probe id and a float array of the sample values
func readGeneBlock(path string, offset int64, l int) (uint32, []float32, error) {
	// Open the file for reading
	f, err := os.Open(path)

	if err != nil {
		return 0, nil, err
	}

	defer f.Close()

	// Seek to the specified offset
	_, err = f.Seek(offset, 0) // 0 means "from the beginning of the file"

	if err != nil {
		return 0, nil, err
	}

	var probeId uint32

	err = binary.Read(f, binary.LittleEndian, &probeId)

	if err != nil {
		return 0, nil, err
	}

	// Prepare a slice to hold the read values
	data := make([]float32, l)

	// Read the data into the slice
	err = binary.Read(f, binary.LittleEndian, &data)

	if err != nil {
		return 0, nil, err
	}

	return probeId, data, nil
}

// func read(f *os.File, offset int, length int) ([]byte, error) {
// 	buf := make([]byte, length)
// 	_, err := f.ReadAt(buf, int64(offset))
// 	if err != nil {
// 		return nil, err
// 	}
// 	return buf, nil
// }

// func  FindMicroarrayValues(dataset string,
// 	exprTypeId string,
// 	genes []string,
// 	isAdmin bool,
// 	permissions []string) (*SearchResults, error) {

// 	probes, err := gdb.FindProbes(genes)

// 	if err != nil {
// 		return nil, err
// 	}

// 	return gdb.Expr(dataset, exprTypeId, probes, isAdmin, permissions)
// }

func MakeInDatasetsSql(query string, datasets []string, namedArgs *[]any) string {

	datasets = collections.TruncateSlice(datasets, gex.MaxDatasets)

	inPlaceholders := make([]string, len(datasets))

	for i, dataset := range datasets {
		ph := fmt.Sprintf("ds%d", i+1)
		inPlaceholders[i] = ":" + ph
		*namedArgs = append(*namedArgs, sql.Named(ph, dataset))
	}

	clause := "d.public_id IN (" + strings.Join(inPlaceholders, ",") + ")"

	return strings.Replace(query, "<<DATASETS>>", clause, 1)

}

func MakeInProbesSql(query string, probes []int, namedArgs *[]any) string {

	probes = collections.TruncateSlice(probes, gex.MaxProbes)

	inPlaceholders := make([]string, len(probes))

	for i, probe := range probes {
		ph := fmt.Sprintf("p%d", i+1)
		inPlaceholders[i] = ":" + ph
		*namedArgs = append(*namedArgs, sql.Named(ph, probe))
	}

	clause := "e.probe_id IN (" + strings.Join(inPlaceholders, ",") + ")"

	return strings.Replace(query, "<<PROBES>>", clause, 1)

}

// func MakeOrderedPatternsClause(query string, list []string) (string, []any) {
// 	if len(list) == 0 {
// 		return "", nil
// 	}

// 	parts := make([]string, len(list))
// 	params := make([]any, 0, len(list)*2)

// 	for i, s := range list {
// 		s = web.FormatParam(s)
// 		idx := i + 1
// 		patternName := fmt.Sprintf("v%d", idx)
// 		ordName := fmt.Sprintf("vo%d", idx)

// 		// Build one row
// 		parts[i] = fmt.Sprintf("(:%s, :%s)", patternName, ordName)

// 		// Bind values
// 		params = append(params,
// 			sql.Named(patternName, s),
// 			sql.Named(ordName, idx),
// 		)
// 	}

// 	patternsSql := "(VALUES " + strings.Join(parts, ", ") + ") AS v(id, ord)"

// 	return strings.Replace(query, "<<PATTERNS>>", patternsSql, 1), params

// }
